//! Shared helpers for root E2E integration tests.
//!
//! Launches built `stream-manager` and `partition-manager` binaries as isolated
//! single-voter Raft child processes so root tests exercise only public wire
//! contracts and keep `lake-stream` free of manager/database crate dependencies.

#![allow(dead_code)]

use std::fmt::Write as _;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::partition::PartitionConfig;
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{FailoverConfig, PartitionTableConfig, PartitionWalClass};
use common::types::NodeState;
use partition_api::control::{Change, Command as PmCommand, Directory, Rejection};
use partition_client::{BrokerMetadataClient, Managers};
use partition_server::WalStorageClass;
use tempfile::TempDir;
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};
use uuid::Uuid;

pub const TEST_PS_RPC_KEY_ENV: &str = "LAKE_TEST_PS_RPC_KEY";

pub fn ensure_test_ps_rpc_key() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        if std::env::var(TEST_PS_RPC_KEY_ENV)
            .map(|v| v.len() >= 32)
            .unwrap_or(false)
        {
            return;
        }
        let key = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        // SAFETY: initialized once under `OnceLock` at serial test startup before PS workers read it.
        unsafe {
            std::env::set_var(TEST_PS_RPC_KEY_ENV, key);
        }
    });
}

/// Locate a sibling workspace binary (e.g. `stream-manager`, `partition-manager`)
/// in the same Cargo target profile directory as the `broker` binary.
pub fn sibling_bin(name: &str) -> PathBuf {
    let bin = Path::new(env!("CARGO_BIN_EXE_broker")).with_file_name(name);
    assert!(
        bin.is_file(),
        "sibling binary `{name}` not found at {}; run `cargo build --locked -p {name}` first",
        bin.display()
    );
    bin
}

/// Reserve and release an ephemeral loopback TCP port.
pub fn allocate_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral loopback port")
        .local_addr()
        .unwrap()
        .port()
}

/// Disposable single-voter Raft `stream-manager` child process.
pub struct DisposableSm {
    pub addr: String,
    pub health_addr: String,
    child: Child,
    _tmp: TempDir,
}

impl DisposableSm {
    pub async fn start() -> Self {
        Self::start_with_retention(0, 60).await
    }

    pub async fn start_with_retention(
        metadata_retention_secs: u64,
        metadata_gc_interval_secs: u64,
    ) -> Self {
        let tmp = tempfile::tempdir().expect("create SM tempdir");
        let port = allocate_port();
        let health_port = allocate_port();
        let raft_port = allocate_port();
        let addr = format!("127.0.0.1:{port}");
        let health_addr = format!("127.0.0.1:{health_port}");
        let raft_dir = tmp.path().join("sm-raft");
        let cfg_path = tmp.path().join("sm.toml");

        let toml = format!(
            r#"bind_ip = "127.0.0.1"
port = {port}
health_port = {health_port}
metadata_backend = "raft"
raft_bootstrap = true
controller_interval_ms = 500
metadata_retention_secs = {metadata_retention_secs}
metadata_gc_interval_secs = {metadata_gc_interval_secs}
raft_node_id = 1
raft_data_dir = {raft_dir:?}

[[raft_peers]]
node_id = 1
raft_addr = "127.0.0.1:{raft_port}"
rpc_addr = "{addr}"
"#
        );
        std::fs::write(&cfg_path, toml).expect("write sm.toml");

        let mut cmd = Command::new(sibling_bin("stream-manager"));
        cmd.arg("--config")
            .arg(&cfg_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let child = cmd.spawn().expect("spawn stream-manager");

        let instance = Self {
            addr,
            health_addr,
            child,
            _tmp: tmp,
        };
        instance.wait_ready().await;
        instance
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    async fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Ok(client) =
                StreamClient::connect(&self.addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                    .await
                && client.describe_node(None).await.is_ok()
            {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "disposable stream-manager at {} did not become ready within 15s",
            self.addr
        );
    }

    /// Poll SM via public `StreamClient::describe_node(None)` until at least
    /// `expected_count` ExtentNodes are registered as `Alive`.
    pub async fn wait_alive_nodes(&self, expected_count: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut last_count = 0usize;
        while Instant::now() < deadline {
            if let Ok(client) =
                StreamClient::connect(&self.addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                    .await
                && let Ok(nodes) = client.describe_node(None).await
            {
                last_count = nodes.iter().filter(|n| n.state == NodeState::Alive).count();
                if last_count >= expected_count {
                    return;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "timed out waiting for {expected_count} alive ExtentNodes (only {last_count} registered)"
        );
    }

    pub async fn stop(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

impl Drop for DisposableSm {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// Execute one PM control command over the public control RPC, retrying on
/// concurrent PS `StaleRevision`/`StaleTerm` updates.
pub async fn pm_exec_via(managers: &Managers, change: Change) {
    for _ in 0..32 {
        let dir = managers.directory().await.expect("pm directory");
        let cmd = PmCommand {
            term: dir.term,
            request: Uuid::new_v4(),
            expected_revision: dir.map.revision,
            change: change.clone(),
        };
        match managers.publish(cmd).await.expect("pm publish") {
            Ok(_) => return,
            Err(Rejection::StaleRevision | Rejection::StaleTerm) => continue,
            Err(rejection) => panic!("PM command rejected: {rejection:?}"),
        }
    }
    panic!("unable to commit PM command due to concurrent PS updates");
}

/// Execute one PM control command against a [`DisposablePm`].
pub async fn pm_exec(pm: &DisposablePm, change: Change) {
    pm_exec_via(&pm.managers, change).await;
}

/// Disposable single-voter Raft `partition-manager` child process.
pub struct DisposablePm {
    pub addr: String,
    pub lifecycle_addr: String,
    pub health_addr: String,
    pub managers: Managers,
    child: Child,
    _tmp: TempDir,
}

impl DisposablePm {
    pub async fn start(cluster: &str) -> Self {
        Self::start_with_options(
            cluster,
            FailoverConfig::default(),
            Vec::new(),
            10_000,
            &[100, 10],
        )
        .await
    }

    pub async fn start_with_broker_ttl(cluster: &str, broker_ttl_ms: u64) -> Self {
        Self::start_with_options(
            cluster,
            FailoverConfig::default(),
            Vec::new(),
            broker_ttl_ms,
            &[100, 10],
        )
        .await
    }

    pub async fn start_managed(
        cluster: &str,
        failover: FailoverConfig,
        tables: Vec<PartitionTableConfig>,
    ) -> Self {
        Self::start_with_options(cluster, failover, tables, 10_000, &[100, 10]).await
    }

    pub async fn start_with_options(
        cluster: &str,
        failover: FailoverConfig,
        tables: Vec<PartitionTableConfig>,
        broker_ttl_ms: u64,
        atg_thresholds: &[u32],
    ) -> Self {
        Self::start_with_offload(cluster, failover, tables, broker_ttl_ms, atg_thresholds, 0).await
    }

    pub async fn start_with_offload(
        cluster: &str,
        failover: FailoverConfig,
        tables: Vec<PartitionTableConfig>,
        broker_ttl_ms: u64,
        atg_thresholds: &[u32],
        offload_dev_rf: u8,
    ) -> Self {
        ensure_test_ps_rpc_key();
        let tmp = tempfile::tempdir().expect("create PM tempdir");
        let listen_port = allocate_port();
        let lifecycle_port = allocate_port();
        let health_port = allocate_port();
        let raft_port = allocate_port();
        let addr = format!("127.0.0.1:{listen_port}");
        let lifecycle_addr = format!("127.0.0.1:{lifecycle_port}");
        let health_addr = format!("127.0.0.1:{health_port}");
        let raft_dir = tmp.path().join("pm-raft");
        let cfg_path = tmp.path().join("pm.toml");
        let expected_tables: Vec<u32> = tables.iter().map(|t| t.id).collect();

        let mut toml = format!(
            r#"listen = "{addr}"
lifecycle_listen = "{lifecycle_addr}"
health_listen = "{health_addr}"
cluster = {cluster:?}
metadata_backend = "raft"
raft_bootstrap = true
raft_node_id = 1
raft_data_dir = {raft_dir:?}

[[raft_peers]]
node_id = 1
raft_addr = "127.0.0.1:{raft_port}"
rpc_addr = ""

[failover]
enabled = {fo_enabled}
reconcile_interval_ms = {fo_interval}
heartbeat_timeout_ms = {fo_hb}
grant_expiry_wait_ms = {fo_grant}
max_concurrent_recoveries = {fo_max}
retry_backoff_ms = {fo_retry}

[broker_metadata]
broker_ttl_ms = {broker_ttl_ms}
atg_generalize_thresholds = {atg_thresholds:?}
offload_dev_rf = {offload_dev_rf}
"#,
            fo_enabled = failover.enabled,
            fo_interval = failover.reconcile_interval_ms,
            fo_hb = failover.heartbeat_timeout_ms,
            fo_grant = failover.grant_expiry_wait_ms,
            fo_max = failover.max_concurrent_recoveries,
            fo_retry = failover.retry_backoff_ms,
        );

        for table in &tables {
            let sc = match table.storage_class {
                PartitionWalClass::S3 => "s3",
                PartitionWalClass::JournalS3 => "journal_s3",
            };
            let _ = write!(
                toml,
                r#"
[[tables]]
id = {id}
base_url = {base_url:?}
storage_class = "{sc}"
replication_factor = {rf}
"#,
                id = table.id,
                base_url = table.base_url,
                rf = table.replication_factor,
            );
            for range in &table.ranges {
                let _ = writeln!(toml, "\n[[tables.ranges]]\nid = {}", range.id);
                if let Some(lower) = &range.lower {
                    let _ = writeln!(
                        toml,
                        "[tables.ranges.lower]\nnamespace = {}\nkey = {:?}",
                        lower.namespace, lower.key
                    );
                }
                if let Some(upper) = &range.upper {
                    let _ = writeln!(
                        toml,
                        "[tables.ranges.upper]\nnamespace = {}\nkey = {:?}",
                        upper.namespace, upper.key
                    );
                }
            }
        }

        std::fs::write(&cfg_path, toml).expect("write pm.toml");

        let mut cmd = Command::new(sibling_bin("partition-manager"));
        cmd.arg(&cfg_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let child = cmd.spawn().expect("spawn partition-manager");

        let managers = Managers {
            cluster: cluster.to_owned(),
            endpoints: vec![addr.clone()],
            lifecycle_endpoints: vec![lifecycle_addr.clone()],
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        while managers.directory().await.is_err() {
            assert!(
                Instant::now() < deadline,
                "PM Raft leader election timed out at {addr}"
            );
            sleep(Duration::from_millis(50)).await;
        }
        let instance = Self {
            addr,
            lifecycle_addr,
            health_addr,
            managers,
            child,
            _tmp: tmp,
        };
        for table in expected_tables {
            instance.wait_table_bootstrapped(table).await;
        }
        instance
    }

    /// Fetch the PM failover controller metrics snapshot over HTTP `/failover`.
    pub async fn failover_metrics(&self) -> serde_json::Value {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(&self.health_addr)
            .await
            .expect("connect PM health endpoint");
        s.write_all(b"GET /failover HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write GET /failover");
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await.expect("read /failover");
        let text = String::from_utf8_lossy(&raw);
        let body = text.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or(&text);
        serde_json::from_str(body).expect("parse /failover JSON")
    }

    pub async fn directory(&self) -> Directory {
        self.managers.directory().await.expect("pm directory")
    }

    pub async fn view(&self) -> partition_api::control::ControlView {
        self.managers.view().await.expect("pm view")
    }

    pub fn broker_client(&self) -> BrokerMetadataClient {
        self.managers.broker_metadata()
    }

    pub async fn exec(&self, change: Change) {
        pm_exec_via(&self.managers, change).await;
    }

    pub async fn wait_table_bootstrapped(&self, table: u32) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(dir) = self.managers.directory().await
                && dir.map.tables.contains_key(&table)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "PM did not bootstrap managed table {table}"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn wait_table_routes(&self, table: u32, expected_ranges: usize) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(dir) = self.managers.directory().await
                && let Some(specs) = dir.map.tables.get(&table)
                && specs.len() == expected_ranges
                && specs
                    .iter()
                    .all(|s| dir.map.routes.contains_key(&s.range.id.0))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "PM did not publish {expected_ranges} route(s) for table {table}"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn partition_config(&self, replication_factor: u8) -> PartitionConfig {
        self.partition_config_with_class(replication_factor, WalStorageClass::JournalS3)
    }

    pub fn partition_config_with_class(
        &self,
        replication_factor: u8,
        storage_class: WalStorageClass,
    ) -> PartitionConfig {
        PartitionConfig {
            manager_addrs: vec![self.addr.clone()],
            lifecycle_manager_addrs: vec![self.lifecycle_addr.clone()],
            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
            replication_factor,
            storage_class,
            ..Default::default()
        }
    }

    pub async fn stop(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

impl Drop for DisposablePm {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// PM can publish a route before the owner has read it back and activated its grant.
pub async fn wait_for_grants(ctx: &BrokerContext, expected: &[(u64, u64)]) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let active = ctx.hosted_status();
        if expected.iter().all(|grant| active.contains(grant)) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "broker {} waiting for grants {expected:?}, active: {active:?}",
            ctx.config.broker_id
        );
        sleep(Duration::from_millis(50)).await;
    }
}

pub async fn wait_for_initial_grants(
    ctx: &BrokerContext,
    broker_idx: usize,
    assignments: &[(u64, usize)],
) {
    let expected: Vec<_> = assignments
        .iter()
        .filter(|&&(_, owner)| owner == broker_idx)
        .map(|&(id, _)| (id, 1))
        .collect();
    wait_for_grants(ctx, &expected).await;
}

/// Initialize logging via `logforth`, respecting `RUST_LOG` with fallback to `default_level`.
pub fn init_logging(default_level: &str) {
    lake_stream::telemetry::init_logging(default_level);
}
