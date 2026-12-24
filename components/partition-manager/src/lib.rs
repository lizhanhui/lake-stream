//! Independent control plane for static partition maps. Never grants storage leases.
mod model;
mod mysql;
mod raft;
mod wire;
pub use model::*;
pub use raft::Peer;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum Config {
    Mysql {
        cluster: String,
        url_env: String,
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
pub struct Manager(Backend, String);
impl Manager {
    pub async fn start(config: Config) -> Result<Self> {
        let cluster = match &config {
            Config::Mysql { cluster, .. } | Config::Raft { cluster, .. } => cluster,
        };
        if cluster.is_empty() || cluster.len() > 128 {
            return Err("invalid PM cluster name".into());
        }
        let name = cluster.clone();
        Ok(Self(
            match config {
                Config::Mysql {
                    cluster,
                    url_env,
                    lease_ms,
                } => {
                    if !(500..=60000).contains(&lease_ms) {
                        return Err("lease_ms must be 500..60000".into());
                    }
                    Backend::Mysql(
                        mysql::Store::start(
                            cluster,
                            &std::env::var(url_env)?,
                            Duration::from_millis(lease_ms),
                        )
                        .await?,
                    )
                }
                Config::Raft {
                    cluster,
                    node_id,
                    peers,
                    data_dir,
                    bootstrap,
                } => Backend::Raft(
                    raft::Store::start(cluster, node_id, peers, data_dir, bootstrap).await?,
                ),
            },
            name,
        ))
    }
    pub async fn view(&self) -> Result<View> {
        match &self.0 {
            Backend::Mysql(s) => s.view().await,
            Backend::Raft(s) => s.view().await,
        }
    }
    pub async fn execute(&self, cmd: Command) -> Result<Outcome> {
        if serde_json::to_vec(&cmd)?.len() > 512 * 1024 {
            return Ok(Err(Rejection::Capacity));
        }
        match &self.0 {
            Backend::Mysql(s) => s.execute(cmd).await,
            Backend::Raft(s) => s.execute(cmd).await,
        }
    }
    pub async fn stop(&self) -> Result<()> {
        match &self.0 {
            Backend::Mysql(s) => s.stop().await,
            Backend::Raft(s) => s.stop().await,
        }
    }
}

#[derive(Serialize, Deserialize)]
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

impl Manager {
    async fn handle(&self, request: Request) -> Result<Reply> {
        match request {
            Request::View => self.view().await.map(Reply::View),
            Request::Map => self.view().await.map(|v| Reply::Map(v.catalog.map)),
            Request::Execute(cmd) => self.execute(cmd).await.map(Reply::Outcome),
            Request::Directory { cluster } if cluster == self.1 => {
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
                if cluster == self.1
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

/// Trusted control network only. No user keys or user operations on this endpoint.
pub async fn serve(socket: tokio::net::TcpListener, pm: std::sync::Arc<Manager>) -> Result<()> {
    let mut jobs = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            Some(_)=jobs.join_next()=>{},
            incoming=socket.accept(),if jobs.len()<64=>{
                let (mut io,_)=incoming?;
                let pm=pm.clone();
                jobs.spawn(tokio::time::timeout(Duration::from_secs(10),async move {
                    let request:Request=wire::receive(&mut io,1024*1024).await?;
                    let reply=pm.handle(request).await.unwrap_or(Reply::Unavailable);
                    wire::send(&mut io,&reply,4*1024*1024).await
                }));
            }
        }
    }
}
