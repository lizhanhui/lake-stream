//! Assemble the optional broker client and own storage/listener lifetimes here.
use crate::config::BrokerConfig;
use broker_kv::{
    Error, Managers, PartitionClient, Result, invalid,
    rpc::{Auth, MAX_TIMEOUT_MS},
};
use client::ClusterClient;
use partition_server::{HostConfig, PartitionServer, PartitionStore};
use serde::Deserialize;
use std::sync::Arc;
use tokio::{net::TcpListener, task::JoinHandle};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionConfig {
    pub managers: Managers,
    pub rpc_key_env: String,
    pub timeout_ms: u64,
    pub host: Option<HostConfig>,
}

pub(crate) enum Engine {
    Local(Arc<PartitionStore>),
    Hosted(Arc<PartitionServer>, JoinHandle<()>),
}
impl Engine {
    pub async fn close(&self) -> Result<()> {
        match self {
            Self::Local(store) => store.close().await,
            Self::Hosted(server, listener) => {
                listener.abort();
                server.close().await
            }
        }
    }
}
impl Drop for Engine {
    fn drop(&mut self) {
        if let Self::Hosted(_, listener) = self {
            listener.abort();
        }
    }
}

pub(crate) async fn start(
    config: &BrokerConfig,
    client: Arc<ClusterClient>,
) -> Result<(Option<PartitionClient>, Option<Engine>)> {
    let cluster = &config.cluster_id;
    let cfg = match (&config.local_kv, &config.partition) {
        (None, None) => return Ok((None, None)),
        (Some(_), Some(_)) => return Err(invalid("choose local_kv or partition, not both")),
        (Some(local), None) => {
            let store = Arc::new(PartitionStore::start(local, cluster, client).await?);
            return Ok((
                Some(PartitionClient::local(store.clone())),
                Some(Engine::Local(store)),
            ));
        }
        (None, Some(cfg)) => cfg,
    };
    if !(1..=MAX_TIMEOUT_MS).contains(&cfg.timeout_ms) {
        return Err(invalid("invalid PS timeout"));
    }
    let auth =
        Auth::new(std::env::var(&cfg.rpc_key_env).map_err(|_| invalid("missing PS RPC key"))?)?;
    let pm = &cfg.managers;
    let directory = pm.directory().await?;
    let Some(host) = &cfg.host else {
        let kv = PartitionClient::routed(pm.clone(), directory.map, None, auth, cfg.timeout_ms)?;
        return Ok((Some(kv), None));
    };
    let listener = TcpListener::bind(&host.listen)
        .await
        .map_err(|e| Error::Storage {
            message: e.to_string(),
        })?;
    let mut assignments = Vec::new();
    let mut pending = Vec::new();
    for spec in &host.partitions {
        let a = if let Some(p) = directory.pending.get(&spec.id) {
            pending.push(p);
            &p.assignment
        } else {
            if matches!(spec.mode, partition_server::OpenMode::Create) {
                return Err(invalid(
                    "a published range must reopen its existing binding",
                ));
            }
            directory
                .map
                .routes
                .get(&spec.id)
                .ok_or(Error::StaleRoute)?
        };
        assignments.push(a.clone());
    }
    let server =
        Arc::new(PartitionServer::open(host, &directory.map, &assignments, cluster, client).await?);
    let ready = async {
        for p in pending {
            pm.publish(p).await?;
        }
        let map = pm.directory().await?.map;
        server.verify(&map)?;
        PartitionClient::routed(
            pm.clone(),
            map,
            Some((host.server.clone(), server.clone())),
            auth.clone(),
            cfg.timeout_ms,
        )
    }
    .await;
    match ready {
        Ok(kv) => {
            let task = server.listen(listener, auth);
            Ok((Some(kv), Some(Engine::Hosted(server, task))))
        }
        Err(e) => {
            let _ = server.close().await;
            Err(e)
        }
    }
}
