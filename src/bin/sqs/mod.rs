//! Standalone roles. Neither startup path loads the application broker configuration.
mod health;
#[cfg(test)]
mod tests;

use std::env;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::partition::{PartitionConfig, PartitionRuntime};
use broker_kv::PartitionKey;
use broker_kv::control::PartitionMap;
use client::ClusterClient;
use partition_server::{LocalConfig, OpenMode, WalStorageClass};
use protocol_sqs::{SqsConfig, SqsContext, SqsServer};
use serde::Deserialize;
use tokio::fs;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use self::health::Health;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Role {
    Sqs,
    Host,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SqsRuntimeConfig {
    cluster_id: String,
    sm_addrs: Vec<String>,
    health_listen: SocketAddr,
    partition: Option<PartitionConfig>,
    local_kv: Option<LocalConfig>,
    sqs: Option<SqsConfig>,
    #[serde(default)]
    provision: bool,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl SqsRuntimeConfig {
    fn validate(&self, role: Role) -> io::Result<()> {
        if self.cluster_id.trim().is_empty()
            || self.sm_addrs.is_empty()
            || self.sm_addrs.iter().any(|addr| addr.trim().is_empty())
        {
            return Err(invalid("cluster_id and sm_addrs are required"));
        }
        if self.partition.is_some() == self.local_kv.is_some() {
            return Err(invalid("configure exactly one of partition or local_kv"));
        }
        if let Some(cfg) = &self.partition
            && (cfg.managers.cluster != self.cluster_id || cfg.managers.endpoints.is_empty())
        {
            return Err(invalid("PM endpoints and matching cluster_id are required"));
        }
        let host = self.partition.as_ref().and_then(|p| p.host.as_ref());
        if role == Role::Host && (self.sqs.is_some() || self.provision || host.is_none()) {
            return Err(invalid(
                "--partition-host-only requires partition.host without sqs or provision",
            ));
        }
        if role == Role::Sqs && self.sqs.is_none() {
            return Err(invalid("--sqs-only requires sqs"));
        }
        let mut ports = vec![self.health_listen.port()];
        if let Some(host) = host {
            let listen = host
                .listen
                .parse::<SocketAddr>()
                .map_err(|_| invalid("invalid partition.host.listen"))?;
            ports.push(listen.port());
            if host.storage_class != WalStorageClass::JournalS3 || host.replication_factor < 3 {
                return Err(invalid(
                    "partition.host requires JournalS3 with at least three replicas",
                ));
            }
        }
        if let Some(sqs) = &self.sqs {
            ports.push(sqs.listen.port());
            if sqs.table <= 1 {
                return Err(invalid("SQS requires a dedicated KV table"));
            }
            if let Some(local) = &self.local_kv {
                if local.range.table.0 != sqs.table
                    || local.range.lower.is_some()
                    || local.range.upper.is_some()
                {
                    return Err(invalid("local_kv must cover the full SQS table"));
                }
                if local.storage_class != WalStorageClass::JournalS3 || local.replication_factor < 3
                {
                    return Err(invalid(
                        "local_kv requires JournalS3 with at least three replicas",
                    ));
                }
                if matches!(local.mode, OpenMode::Create) && !self.provision {
                    return Err(invalid("local_kv creation requires explicit provisioning"));
                }
            }
            if let Some(partition) = &self.partition {
                let rpc = env::var_os(&partition.rpc_key_env);
                let shared = |key: &str| {
                    key == partition.rpc_key_env || (rpc.is_some() && env::var_os(key) == rpc)
                };
                if shared(&sqs.receipt_key_env)
                    || shared(&sqs.pagination_key_env)
                    || sqs
                        .previous_receipt_key_envs
                        .iter()
                        .chain(&sqs.previous_pagination_key_envs)
                        .any(|key| shared(key))
                    || sqs.identities.iter().any(|id| {
                        shared(&id.access_key_env)
                            || shared(&id.secret_key_env)
                            || id.token_env.as_deref().is_some_and(shared)
                    })
                {
                    return Err(invalid(
                        "PS RPC keys must be independent of SQS credentials",
                    ));
                }
            }
        }
        ports.sort_unstable();
        if ports.contains(&0) || ports.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(invalid("listener ports must be distinct and nonzero"));
        }
        Ok(())
    }
}

pub(super) async fn run(role: Role, path: &str) -> io::Result<()> {
    let text = fs::read_to_string(path).await?;
    // Never include a TOML fragment in a diagnostic: it may contain an inline secret.
    let cfg: SqsRuntimeConfig =
        toml::from_str(&text).map_err(|_| invalid("invalid standalone runtime TOML"))?;
    cfg.validate(role)?;
    let admin = TcpListener::bind(cfg.health_listen).await?;
    let listener = match &cfg.sqs {
        Some(sqs) => Some(TcpListener::bind(sqs.listen).await?),
        None => None,
    };
    let ps = match cfg.partition.as_ref().and_then(|p| p.host.as_ref()) {
        Some(host) => Some(TcpListener::bind(&host.listen).await?),
        None => None,
    };
    let health = Arc::new(Health::default());
    let stop = CancellationToken::new();
    let admin_task = tokio::spawn(health.clone().serve(admin, stop.clone()));
    let result = serve(cfg, &health, listener, ps).await;
    stop.cancel();
    let joined = admin_task.await;
    if let Some(storage) = health.storage.get() {
        storage
            .close()
            .await
            .map_err(|_| io::Error::other("partition close failed"))?;
    }
    joined.map_err(io::Error::other)?;
    result
}

async fn serve(
    config: SqsRuntimeConfig,
    health: &Health,
    listener: Option<TcpListener>,
    ps: Option<TcpListener>,
) -> io::Result<()> {
    let client = Arc::new(ClusterClient::new(config.sm_addrs));
    let storage = PartitionRuntime::start(
        &config.cluster_id,
        config.local_kv.as_ref(),
        config.partition.as_ref(),
        client.clone(),
        ps,
    )
    .await
    .map_err(|_| {
        io::Error::other("partition startup failed; check configuration, PM assignment and storage")
    })?
    .ok_or_else(|| invalid("missing partition client"))?;
    let storage = health.storage.get_or_init(|| Arc::new(storage));
    let mut server = None;
    let table = config.sqs.as_ref().map(|sqs| sqs.table);
    if let (Some(sqs), Some(listener)) = (config.sqs, listener) {
        let ctx = SqsContext::new(config.cluster_id, sqs, storage.kv.clone(), client.clone())
            .map_err(|_| invalid("invalid SQS settings or missing credentials"))?;
        ctx.set_ready(false);
        health.sqs.get_or_init(|| ctx.clone());
        server = Some(SqsServer::start_with_context(listener, ctx).await?);
    }
    let mut provision = config.provision;
    let wall = SystemTime::now();
    let start = Instant::now();
    let monitor = async {
        let mut previous = None;
        loop {
            let probe = check_dependencies(
                &client,
                config.partition.as_ref(),
                storage,
                health.sqs.get(),
                table,
                provision,
            );
            let result = if !clock_ok(wall, start.elapsed(), SystemTime::now()) {
                Err("clock drift")
            } else {
                timeout(Duration::from_secs(5), probe)
                    .await
                    .unwrap_or(Err("probe timeout"))
            };
            if previous != Some(result) {
                match result {
                    Ok(()) => log::info!("standalone runtime ready"),
                    Err(reason) => log::warn!("standalone runtime not ready: {reason}"),
                }
                health.set_ready(result.is_ok());
                previous = Some(result);
            }
            if result.is_ok() {
                provision = false;
            }
            sleep(Duration::from_secs(2)).await;
        }
    };
    tokio::select! {
        _ = super::shutdown_signal() => {},
        _ = monitor => unreachable!(),
    }
    health.set_ready(false);
    if let Some(server) = server {
        server.stop().await;
    }
    Ok(())
}

fn clock_ok(base: SystemTime, elapsed: Duration, now: SystemTime) -> bool {
    base >= UNIX_EPOCH
        && now
            .duration_since(base)
            .is_ok_and(|wall| wall.abs_diff(elapsed) <= Duration::from_millis(250))
}

async fn check_dependencies(
    client: &ClusterClient,
    partition: Option<&PartitionConfig>,
    storage: &PartitionRuntime,
    ctx: Option<&Arc<SqsContext>>,
    table: Option<u32>,
    provision: bool,
) -> Result<(), &'static str> {
    client.ping_sm().await.map_err(|_| "SM unavailable")?;
    let Some(partition) = partition else {
        return ctx
            .ok_or("missing local context")?
            .probe(provision)
            .await
            .map_err(|_| "local sentinel probe failed");
    };
    let map = partition
        .managers
        .directory()
        .await
        .map_err(|_| "PM unavailable")?
        .map;
    if let Some(host) = &partition.host {
        let active = storage.hosted_status();
        if map.servers.get(&host.server.id) != Some(&host.server)
            || map.routes.values().any(|a| {
                a.server_id == host.server.id
                    && (a.incarnation != host.server.incarnation
                        || !active.contains(&(a.range.id.0, a.epoch)))
            })
        {
            return Err("PS registration or serving grant mismatch");
        }
    }
    let Some(ctx) = ctx else { return Ok(()) };
    let mut keys = probe_keys(&map, table.ok_or("missing SQS table")?)?.into_iter();
    let mut probes = JoinSet::new();
    loop {
        while probes.len() < 8
            && let Some(key) = keys.next()
        {
            let ctx = ctx.clone();
            probes.spawn(async move { ctx.probe_range(key, provision).await });
        }
        match probes.join_next().await {
            None => return Ok(()),
            Some(Ok(Ok(()))) => {}
            _ => return Err("range sentinel probe failed"),
        }
    }
}

/// Probe the inclusive lower bound of every range, including namespace zero.
/// Reject holes, overlaps and provisional routes before any sentinel writes.
fn probe_keys(map: &PartitionMap, table: u32) -> Result<Vec<PartitionKey>, &'static str> {
    let specs = map.tables.get(&table).ok_or("missing SQS table")?;
    let mut keys = Vec::with_capacity(specs.len());
    let mut next = None;
    for spec in specs {
        let range = &spec.range;
        if range.table.0 != table
            || range.validate().is_err()
            || range.lower.as_ref() != next
            || (!keys.is_empty() && next.is_none())
        {
            return Err("invalid SQS table layout");
        }
        let route = map.routes.get(&range.id.0).ok_or("unpublished SQS range")?;
        if route.range != *range
            || route.generation != spec.generation
            || route.epoch == 0
            || !map
                .servers
                .get(&route.server_id)
                .is_some_and(|server| server.incarnation == route.incarnation)
        {
            return Err("stale SQS range assignment");
        }
        keys.push(
            range
                .lower
                .clone()
                .unwrap_or_else(|| PartitionKey::new(0, "")),
        );
        next = range.upper.as_ref();
    }
    if keys.is_empty() || next.is_some() {
        return Err("incomplete SQS table coverage");
    }
    Ok(keys)
}
