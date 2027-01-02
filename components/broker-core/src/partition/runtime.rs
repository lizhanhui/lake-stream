//! Embedded Partition Server and routed KV runtime lifecycle.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use client::ClusterClient;
use partition_client::broker::BrokerPolicy;
use partition_client::control::Server;
use partition_client::rpc::Auth;
use partition_client::{Managers, PartitionClient, Result, StorageSnafu, invalid};
use partition_server::{PartitionServer, ServerMetricsSnapshot};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::supervisor::Supervisor;
use crate::config::BrokerConfig;

/// Pre-validated and pre-bound PS resources created before PM side effects.
pub(crate) struct PreparedPartition {
    auth: Auth,
    server: Arc<PartitionServer>,
    listener: TcpListener,
    listen: String,
    endpoint: String,
    port: u16,
}

impl PreparedPartition {
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

/// Owns the embedded Partition Server and routed KV client for a broker.
/// Stop protocol callers before closing it.
pub struct PartitionRuntime {
    pub kv: PartitionClient,
    managers: Managers,
    identity: Server,
    server: Arc<PartitionServer>,
    supervisor_ref: Arc<Supervisor>,
    listener: Mutex<Option<JoinHandle<()>>>,
    stop: watch::Sender<bool>,
    rpc_stop: watch::Sender<bool>,
    draining: Arc<AtomicBool>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    closed: Mutex<bool>,
}

impl Drop for PartitionRuntime {
    fn drop(&mut self) {
        self.draining.store(true, Ordering::Release);
        self.server.stop_admission();
        let _ = self.rpc_stop.send(true);
        let _ = self.stop.send(true);
        if let Some(task) = self.listener.get_mut() {
            task.abort();
        }
    }
}

impl PartitionRuntime {
    pub fn metrics_snapshot(&self) -> ServerMetricsSnapshot {
        self.server.metrics_snapshot()
    }

    pub(crate) fn identity(&self) -> &Server {
        &self.identity
    }

    pub(crate) fn managers(&self) -> &Managers {
        &self.managers
    }

    /// Only currently valid serving grants, never pending or expired assignments.
    pub fn hosted_status(&self) -> Vec<(u64, u64)> {
        self.server.hosted_status()
    }

    /// Stop accepting new range placements while protocol listeners drain.
    pub(crate) fn begin_drain(&self) {
        if !self.draining.swap(true, Ordering::AcqRel) {
            let supervisor = self.supervisor_ref.clone();
            tokio::spawn(async move {
                let _ =
                    tokio::time::timeout(Duration::from_millis(500), supervisor.send_heartbeat())
                        .await;
            });
        }
    }

    /// Stop placement, admission, grant renewal, RPC, supervisor and ranges once.
    pub async fn close(&self) -> Result<()> {
        let mut closed = self.closed.lock().await;
        if *closed {
            return Ok(());
        }
        self.begin_drain();
        self.server.stop_admission();
        let _ = self.rpc_stop.send(true);
        let _ = self.stop.send(true);
        if let Some(task) = self.listener.lock().await.take() {
            let _ = task.await;
        }
        if let Some(task) = self.supervisor.lock().await.take() {
            let _ = task.await;
        }
        let result = self.server.close().await;
        *closed = true;
        result
    }

    /// Validate credentials and prebind the PS RPC listener before PM side effects.
    pub(crate) async fn prepare(
        broker: &BrokerConfig,
        prebound_listener: Option<TcpListener>,
    ) -> Result<PreparedPartition> {
        let cfg = &broker.partition;
        cfg.validate(false)
            .map_err(|_| invalid("invalid partition configuration"))?;
        let auth =
            Auth::new(std::env::var(&cfg.rpc_key_env).map_err(|_| invalid("missing PS RPC key"))?)?;
        let server =
            Arc::new(PartitionServer::new_with_slatedb(cfg.concurrency, &cfg.slatedb).await?);
        let listener = match prebound_listener {
            Some(l) => l,
            None => TcpListener::bind(cfg.bind_addr(&broker.bind_ip))
                .await
                .map_err(|e| {
                    StorageSnafu {
                        message: e.to_string(),
                    }
                    .build()
                })?,
        };
        let local_addr = listener
            .local_addr()
            .map_err(|_| invalid("invalid PS listener"))?;
        let port = local_addr.port();
        let address = broker.resolved_advertise_host();
        let endpoint = match address.parse::<IpAddr>() {
            Ok(ip) => SocketAddr::new(ip, port).to_string(),
            Err(_) => format!("{}:{port}", address.to_ascii_lowercase()),
        };
        Ok(PreparedPartition {
            auth,
            server,
            listener,
            listen: local_addr.to_string(),
            endpoint,
            port,
        })
    }

    /// Enroll this PS boot with PM, start authenticated RPC and supervisor, and
    /// announce placement readiness before any protocol listener waits on tables.
    pub(crate) async fn start(
        prepared: PreparedPartition,
        broker: &BrokerConfig,
        policy: BrokerPolicy,
        client: Arc<ClusterClient>,
        fenced: watch::Receiver<bool>,
    ) -> Result<Self> {
        let cfg = &broker.partition;
        let cluster = broker.cluster_id.as_str();
        let pm = cfg.managers(cluster);
        let session = Uuid::new_v4();
        let boot = pm.prepare_enrollment(prepared.endpoint, session).await?;
        let (identity, directory) = pm.enroll(&boot).await?;
        if directory.map.servers.get(&identity.id) != Some(&identity)
            || directory.map.enrolled.get(&identity.id).copied() != Some(session)
        {
            return Err(invalid("PS registration mismatch"));
        }
        let kv = PartitionClient::routed(
            pm.clone(),
            directory.map,
            Some((identity.clone(), prepared.server.clone())),
            prepared.auth.clone(),
            cfg.timeout_ms,
        )?;
        let host = cfg
            .host_config(identity.clone(), prepared.listen)
            .with_db_cache(prepared.server.db_cache());
        let draining = Arc::new(AtomicBool::new(false));
        let (stop, stop_rx) = watch::channel(false);
        let (rpc_stop, rpc_stop_rx) = watch::channel(false);
        let supervisor = Arc::new(Supervisor {
            pm: pm.clone(),
            config: host,
            mqtt_table: broker.mqtt_retained_table_id,
            policy,
            server: prepared.server.clone(),
            cluster: cluster.to_owned(),
            client,
            session,
            draining: draining.clone(),
            rpc_stop: rpc_stop.clone(),
            loading_ranges: StdMutex::new(BTreeMap::new()),
            failed_loads: StdMutex::new(BTreeMap::new()),
        });
        let listener =
            prepared
                .server
                .listen_with_stop(prepared.listener, prepared.auth, rpc_stop_rx);
        let supervisor_task = tokio::spawn(supervisor.clone().run(stop_rx, fenced));
        // Placement eligibility does not depend on owning any ranges or serving protocols.
        let _ = tokio::time::timeout(Duration::from_millis(500), supervisor.send_heartbeat()).await;
        Ok(Self {
            kv,
            managers: pm,
            identity,
            server: prepared.server,
            supervisor_ref: supervisor,
            listener: Mutex::new(Some(listener)),
            stop,
            rpc_stop,
            draining,
            supervisor: Mutex::new(Some(supervisor_task)),
            closed: Mutex::new(false),
        })
    }
}
