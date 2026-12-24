//! Independent control plane for static partition maps. Never grants storage leases.
mod model;
mod mysql;
mod raft;
mod router;
use router::PmRequestRouter;
use std::sync::Arc;
use tokio::net::TcpListener;
mod wire;
pub use model::*;
pub use raft::Peer;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn default_mysql_host() -> String {
    common::config::StreamManagerConfig::default().mysql_host
}
fn default_mysql_port() -> u16 {
    common::config::StreamManagerConfig::default().mysql_port
}
fn default_mysql_username() -> String {
    common::config::StreamManagerConfig::default().mysql_username
}
fn default_mysql_password() -> String {
    common::config::StreamManagerConfig::default().mysql_password
}
fn default_mysql_database() -> String {
    common::config::StreamManagerConfig::default().mysql_database
}
fn default_mysql_max_connections() -> u32 {
    8
}
fn default_lease_ms() -> u64 {
    3000
}

#[derive(Clone, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum Config {
    Mysql {
        node_id: u64,
        peer_addr: String,
        cluster: String,
        #[serde(default = "default_mysql_host")]
        mysql_host: String,
        #[serde(default = "default_mysql_port")]
        mysql_port: u16,
        #[serde(default = "default_mysql_username")]
        mysql_username: String,
        #[serde(default = "default_mysql_password")]
        mysql_password: String,
        #[serde(default = "default_mysql_database")]
        mysql_database: String,
        #[serde(default = "default_mysql_max_connections")]
        mysql_max_connections: u32,
        #[serde(default = "default_lease_ms")]
        lease_ms: u64,
    },
    Raft {
        cluster: String,
        node_id: u64,
        peers: Vec<Peer>,
        data_dir: PathBuf,
        #[serde(default)]
        bootstrap: bool,
    },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct View {
    pub term: u64,
    pub catalog: Catalog,
}

enum Backend {
    Mysql(mysql::Store),
    Raft(raft::Store),
}
struct Local {
    peer: Peer,
    cluster: String,
    backend: Backend,
}

pub struct Manager {
    local: Arc<Local>,
    router: PmRequestRouter,
    listener: tokio::task::JoinHandle<()>,
}
impl Drop for Manager {
    fn drop(&mut self) {
        self.listener.abort();
    }
}
impl Manager {
    pub async fn start(config: Config, rocksdb: &common::config::RocksDbConfig) -> Result<Self> {
        let cluster = match &config {
            Config::Mysql { cluster, .. } | Config::Raft { cluster, .. } => cluster.clone(),
        };
        if cluster.is_empty() || cluster.len() > 128 {
            return Err("invalid PM cluster name".into());
        }
        let (backend, peer, socket) = match config {
            Config::Mysql {
                node_id,
                peer_addr,
                mysql_host,
                mysql_port,
                mysql_username,
                mysql_password,
                mysql_database,
                mysql_max_connections,
                lease_ms,
                ..
            } => {
                if node_id == 0
                    || peer_addr.is_empty()
                    || peer_addr.len() > 512
                    || mysql_host.is_empty()
                    || mysql_database.is_empty()
                    || mysql_max_connections == 0
                    || !(500..=60000).contains(&lease_ms)
                {
                    return Err("invalid PM node_id, peer_addr, MySQL settings or lease_ms".into());
                }
                let socket = TcpListener::bind(&peer_addr).await?;
                let addr = socket.local_addr()?;
                if addr.ip().is_unspecified() {
                    return Err("PM peer_addr must be reachable".into());
                }
                let peer = Peer {
                    id: node_id,
                    addr: addr.to_string(),
                };
                let mysql_url = common::config::StreamManagerConfig {
                    mysql_host,
                    mysql_port,
                    mysql_username,
                    mysql_password,
                    mysql_database,
                    ..Default::default()
                }
                .mysql_url();
                let store = mysql::Store::start(
                    cluster.clone(),
                    &mysql_url,
                    mysql_max_connections,
                    peer.clone(),
                    Duration::from_millis(lease_ms),
                )
                .await?;
                (Backend::Mysql(store), peer, socket)
            }
            Config::Raft {
                node_id,
                peers,
                data_dir,
                bootstrap,
                ..
            } => {
                let peer = peers
                    .iter()
                    .find(|p| p.id == node_id)
                    .ok_or("PM node absent from peer list")?
                    .clone();
                let (store, socket) = raft::Store::start(
                    cluster.clone(),
                    node_id,
                    peers,
                    data_dir,
                    bootstrap,
                    rocksdb,
                )
                .await?;
                (Backend::Raft(store), peer, socket)
            }
        };
        let local = Arc::new(Local {
            backend,
            cluster,
            peer,
        });
        let listener = tokio::spawn(router::listen(socket, Arc::downgrade(&local)));
        Ok(Self {
            local,
            router: PmRequestRouter::default(),
            listener,
        })
    }
    /// Local-only operations for leadership probes and backend tests. RPCs go through the router.
    pub async fn view(&self) -> Result<View> {
        self.local.view().await
    }
    pub async fn execute(&self, command: Command) -> Result<Outcome> {
        self.local.execute(command).await
    }
    pub async fn stop(&self) -> Result<()> {
        self.listener.abort();
        self.local.stop().await
    }
}
impl Local {
    pub async fn view(&self) -> Result<View> {
        match &self.backend {
            Backend::Mysql(s) => s.view().await,
            Backend::Raft(s) => s.view().await,
        }
    }
    pub async fn execute(&self, cmd: Command) -> Result<Outcome> {
        if serde_json::to_vec(&cmd)?.len() > 512 * 1024 {
            return Ok(Err(Rejection::Capacity));
        }
        match &self.backend {
            Backend::Mysql(s) => s.execute(cmd).await,
            Backend::Raft(s) => s.execute(cmd).await,
        }
    }
    pub async fn stop(&self) -> Result<()> {
        match &self.backend {
            Backend::Mysql(s) => s.stop().await,
            Backend::Raft(s) => s.stop().await,
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub enum Request {
    Directory { cluster: String },
    Publish { cluster: String, command: Command },
    View,
    Map,
    Execute(Command),
}
#[derive(Serialize, Deserialize)]
pub enum Reply {
    Directory(Directory),
    View(View),
    Map(PartitionMap),
    Outcome(Outcome),
    Unavailable,
}

impl Local {
    async fn handle(&self, request: Request) -> Result<Reply> {
        match request {
            Request::View => self.view().await.map(Reply::View),
            Request::Map => self.view().await.map(|v| Reply::Map(v.catalog.map)),
            Request::Execute(cmd) => self.execute(cmd).await.map(Reply::Outcome),
            Request::Directory { cluster } if cluster == self.cluster => {
                let view = self.view().await?;
                let c = view.catalog;
                Ok(Reply::Directory(Directory {
                    term: view.term,
                    map: c.map,
                    pending: c.pending,
                    sessions: c.sessions,
                    transfers: c.transfers,
                }))
            }
            Request::Publish { cluster, command }
                if cluster == self.cluster
                    && matches!(
                        command.change,
                        Change::Ready { .. } | Change::Release { .. } | Change::Claim { .. }
                    ) =>
            {
                self.execute(command).await.map(Reply::Outcome)
            }
            _ => Ok(Reply::Unavailable),
        }
    }
}

/// Administrative requests may omit the envelope and receive the ingress default.
#[derive(Deserialize)]
#[serde(untagged)]
enum Incoming {
    Timed(partition_api::control::Timed<Request>),
    Plain(Request),
}

async fn control(mut io: tokio::net::TcpStream, pm: Arc<Manager>) -> Result<()> {
    let start = partition_api::rpc::now_ms()?;
    let msg = wire::receive(&mut io, 1024 * 1024).await?;
    let (deadline, request) = match msg {
        Incoming::Plain(req) => (start + 5000, req),
        Incoming::Timed(t) => (t.deadline_ms, t.request),
    };
    let reply = pm.router.dispatch(&pm.local, request, deadline).await;
    wire::send(&mut io, &reply, 4 * 1024 * 1024).await
}

/// Trusted control network only. Forwarded requests use a separate peer framing domain.
pub async fn serve(socket: TcpListener, pm: Arc<Manager>) -> Result<()> {
    let mut jobs = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            Some(_)=jobs.join_next()=>{},
            incoming=socket.accept(),if jobs.len()<64=>{
                let (io,_)=incoming?;
                jobs.spawn(tokio::time::timeout(Duration::from_secs(12),control(io,pm.clone())));
            }
        }
    }
}
