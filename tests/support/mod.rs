//! Shared helpers for integration tests.

#![allow(dead_code)]

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::partition::PartitionConfig;
use common::config::{
    FailoverConfig, MetadataBackendKind, PartitionManagerConfig, PartitionTableConfig, RaftConfig,
    RaftPeerConfig,
};
use partition_api::control::{Change, Command, Rejection};
use partition_manager::PartitionManager;
use partition_server::WalStorageClass;
use stream_manager::metadata::MetadataStore;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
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

/// Execute one PM control command, retrying on concurrent PS `StaleRevision` updates.
pub async fn pm_exec(pm: &PartitionManager, change: Change) {
    for _ in 0..16 {
        let view = pm.view().await.expect("pm view");
        let cmd = Command {
            term: view.term,
            request: Uuid::new_v4(),
            expected_revision: view.catalog.map.revision,
            change: change.clone(),
        };
        match pm.execute(cmd).await.expect("pm execute") {
            Ok(_) => return,
            Err(Rejection::StaleRevision) => continue,
            Err(rejection) => panic!("PM command rejected: {rejection:?}"),
        }
    }
    panic!("unable to commit PM command due to concurrent PS updates");
}

/// Disposable single-voter Raft `PartitionManager` for hermetic integration tests.
pub struct DisposablePm {
    pub pm: Arc<PartitionManager>,
    pub addr: String,
    serve_task: JoinHandle<()>,
    _tmp: TempDir,
}

impl DisposablePm {
    pub async fn start(cluster: &str) -> Self {
        Self::start_managed(cluster, FailoverConfig::default(), Vec::new()).await
    }

    pub async fn start_managed(
        cluster: &str,
        failover: FailoverConfig,
        tables: Vec<PartitionTableConfig>,
    ) -> Self {
        ensure_test_ps_rpc_key();
        let tmp = tempfile::tempdir().expect("create PM tempdir");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind PM");
        let addr = listener.local_addr().unwrap().to_string();
        let expected_tables: Vec<u32> = tables.iter().map(|t| t.id).collect();
        let cfg = PartitionManagerConfig {
            listen: addr.clone(),
            cluster: cluster.to_owned(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: tmp.path().join("pm").to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: "127.0.0.1:0".into(),
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            failover,
            tables,
            ..Default::default()
        };
        let pm = Arc::new(PartitionManager::start(cfg).await.expect("start PM"));
        let pm_serve = pm.clone();
        let serve_task = tokio::spawn(async move {
            let _ = partition_manager::serve(listener, pm_serve).await;
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while pm.view().await.is_err() {
            assert!(
                Instant::now() < deadline,
                "PM Raft leader election timed out"
            );
            sleep(Duration::from_millis(50)).await;
        }
        let instance = Self {
            pm,
            addr,
            serve_task,
            _tmp: tmp,
        };
        for table in expected_tables {
            instance.wait_table_bootstrapped(table).await;
        }
        instance
    }

    pub async fn wait_table_bootstrapped(&self, table: u32) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(view) = self.pm.view().await
                && view.catalog.map.tables.contains_key(&table)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "PM did not bootstrap managed table {table}: {:?}",
                self.pm.failover_metrics()
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn wait_table_routes(&self, table: u32, expected_ranges: usize) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(view) = self.pm.view().await
                && let Some(specs) = view.catalog.map.tables.get(&table)
                && specs.len() == expected_ranges
                && specs
                    .iter()
                    .all(|s| view.catalog.map.routes.contains_key(&s.range.id.0))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "PM did not publish {expected_ranges} route(s) for table {table}: {:?}",
                self.pm.failover_metrics()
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
            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
            replication_factor,
            storage_class,
            ..Default::default()
        }
    }

    pub async fn stop(self) {
        self.serve_task.abort();
        let _ = self.pm.stop().await;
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

/// Drop all Lake Stream metadata tables and re-apply migrations for a clean slate.
///
/// Returns a connected [`MetadataStore`] ready for assertions.
pub async fn clean_database(mysql_url: &str) -> MetadataStore {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(mysql_url)
        .await
        .expect("failed to connect to MySQL for cleanup");
    for table in &[
        "broker_mqtt_share_cursor",
        "broker_mqtt_will_work",
        "broker_mqtt_purge_work",
        "broker_mqtt_session_index",
        // Drop any legacy pre-M6a session/child/Will tables left over from older branches.
        "broker_mqtt_will",
        "broker_mqtt_qos2_in",
        "broker_mqtt_inflight",
        "broker_mqtt_filter_floor",
        "broker_mqtt_cursor",
        "broker_mqtt_subscription",
        "broker_mqtt_session",
        "broker_shared_sub_route",
        "broker_sub_route",
        "broker_atg_stream",
        "broker_atg_branch",
        "broker_atg_node",
        "broker_producer_id_block",
        "broker_committed_offset",
        "broker_group_member",
        "broker_consumer_group",
        "broker_binding",
        "broker_partition",
        "broker_topic",
        "broker_incarnation_death",
        "broker_node",
        "broker_schema_history",
        "stream_replica",
        "epoch_transition_event",
        "epoch_transition",
        "extent",
        "stream_sequence",
        "stream",
        "node_metrics",
        "stream_manager_leadership",
        "node",
        "refinery_schema_history",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(&pool)
            .await
            .unwrap_or_else(|e| panic!("drop {table}: {e}"));
    }
    pool.close().await;

    let store = MetadataStore::connect(mysql_url)
        .await
        .expect("connect to MySQL for migration");
    store.migrate().await.expect("database migration failed");
    store
}

/// Poll [`MetadataStore`] until any StreamManager acquires leadership, returning its `node_id`.
pub async fn poll_leader(store: &MetadataStore, timeout: Duration) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(Some(leader)) = store.get_leader().await {
            return leader;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for leadership acquisition");
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Poll [`MetadataStore`] until a specific StreamManager `node_id` holds leadership.
pub async fn poll_leader_is(store: &MetadataStore, expected: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(Some(leader)) = store.get_leader().await
            && leader == expected
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for {expected} to become leader");
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Poll [`MetadataStore`] until at least `expected_count` ExtentNodes are registered as `Alive`.
pub async fn poll_alive_nodes(store: &MetadataStore, expected_count: usize, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(nodes) = store.get_alive_nodes().await
            && nodes.len() >= expected_count
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let count = store.get_alive_nodes().await.map(|n| n.len()).unwrap_or(0);
            panic!(
                "timed out waiting for {expected_count} alive ExtentNodes (only {count} registered)"
            );
        }
        sleep(Duration::from_millis(50)).await;
    }
}
