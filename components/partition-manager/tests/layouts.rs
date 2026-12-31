use std::path::Path;

use partition_api::{PartitionId, TableId};
use partition_manager::{
    Change, Command, PartitionManager, PartitionManagerConfig, PartitionManagerError,
    RaftPeerConfig, Rejection, View,
};
use tokio::time::{Duration, sleep, timeout};
use uuid::Uuid;

const TWO_RANGES: &str = r#"
[[tables]]
id = 1
base_url = "s3://bucket/objects"
storage_class = "journal_s3"
replication_factor = 3
[[tables.ranges]]
id = 1
upper = { namespace = 1, key = [128] }
[[tables.ranges]]
id = 2
lower = { namespace = 1, key = [128] }
"#;

#[tokio::test]
async fn reject_invalid_configured_layout_before_opening_the_backend() {
    for layout in [
        TWO_RANGES.replace("id = 2", "id = 1"),
        TWO_RANGES.replace("lower = { namespace = 1", "lower = { namespace = 2"),
        TWO_RANGES.replace("lower = { namespace = 1", "lower = { namespace = 0"),
        TWO_RANGES.replace("s3://bucket", "s3://user@bucket"),
        TWO_RANGES.replace("s3://bucket", "memory://bucket"),
        TWO_RANGES.replace("replication_factor = 3", "replication_factor = 0"),
        TWO_RANGES.replace("replication_factor = 3", "replication_factor = 6"),
        format!("{TWO_RANGES}\n[failover]\nenabled = false"),
        format!("{TWO_RANGES}\n[failover]\ngrant_expiry_wait_ms = 5000"),
        format!("{TWO_RANGES}\n{TWO_RANGES}"),
    ] {
        let cfg: PartitionManagerConfig = toml::from_str(&layout).unwrap();
        let Err(PartitionManagerError::InvalidConfig { message, .. }) =
            PartitionManager::start(cfg).await
        else {
            panic!("invalid layout reached storage startup");
        };
        assert!(message.contains("layout"), "{message}");
        assert!(!message.contains("user@bucket"));
    }
}

fn raft_config(dir: &Path) -> PartitionManagerConfig {
    let mut cfg: PartitionManagerConfig = toml::from_str(TWO_RANGES).unwrap();
    cfg.raft_bootstrap = true;
    cfg.raft.raft_node_id = 1;
    cfg.raft.raft_data_dir = dir.join("raft").to_string_lossy().into_owned();
    cfg.raft.raft_peers = vec![RaftPeerConfig {
        node_id: 1,
        raft_addr: "127.0.0.1:0".into(),
        rpc_addr: String::new(),
    }];
    cfg.failover.reconcile_interval_ms = 50;
    cfg
}

async fn wait_view(pm: &PartitionManager, ready: impl Fn(&View) -> bool) -> View {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(view) = pm.view().await
                && ready(&view)
            {
                return view;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("PM did not converge to the configured layout")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leader_bootstraps_once_and_reopens_without_changing_generations() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = raft_config(dir.path());
    let pm = PartitionManager::start(cfg.clone()).await.unwrap();
    let view = wait_view(&pm, |v| v.catalog.map.tables.contains_key(&1)).await;
    let specs = &view.catalog.map.tables[&1];
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].range.upper, specs[1].range.lower);
    assert_ne!(specs[0].generation, specs[1].generation);
    for spec in specs {
        assert!(spec.managed_failover);
        assert!(spec.binding.starts_with("s3://bucket/objects/"));
        assert!(spec.binding.ends_with(&spec.generation.to_string()));
    }
    assert!(view.catalog.pending.is_empty() && view.catalog.map.routes.is_empty());
    pm.stop().await.unwrap();
    drop(pm);
    cfg.raft_bootstrap = false;
    cfg.tables[0].base_url.push('/');
    let reopened = PartitionManager::start(cfg).await.unwrap();
    let restored = wait_view(&reopened, |_| {
        reopened.failover_metrics().blocked_partitions.len() == 2
    })
    .await;
    assert_eq!(restored.catalog.map, view.catalog.map);
    reopened.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drift_blocks_reconciliation_before_adding_other_tables() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = raft_config(dir.path());
    let pm = PartitionManager::start(cfg.clone()).await.unwrap();
    let initial = wait_view(&pm, |v| v.catalog.map.revision == 1).await;
    pm.stop().await.unwrap();
    drop(pm);
    cfg.raft_bootstrap = false;
    let mut new_table = cfg.tables[0].clone();
    new_table.id = 20;
    new_table.base_url = "s3://bucket/other".into();
    new_table.ranges[0].id = 3;
    new_table.ranges[1].id = 4;
    for change in ["profile", "base", "bounds", "removed", "disabled"] {
        let mut changed = cfg.clone();
        let table = &mut changed.tables[0];
        match change {
            "profile" => table.replication_factor = 2,
            "base" => table.base_url = "s3://bucket/moved".into(),
            "bounds" => {
                table.ranges[0].upper.as_mut().unwrap().key = vec![64];
                table.ranges[1].lower = table.ranges[0].upper.clone();
            }
            "removed" => changed.tables.clear(),
            "disabled" => {
                changed.tables.clear();
                changed.failover.enabled = false;
            }
            _ => unreachable!(),
        }
        if changed.failover.enabled {
            changed.tables.insert(0, new_table.clone());
        }
        let pm = PartitionManager::start(changed).await.unwrap();
        let blocked = wait_view(&pm, |_| pm.failover_metrics().layout_error.is_some()).await;
        assert!(
            pm.failover_metrics()
                .layout_error
                .unwrap()
                .contains("table 1")
        );
        assert_eq!(blocked.catalog, initial.catalog);
        pm.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_reconciler_can_add_a_managed_table() {
    let dir = tempfile::tempdir().unwrap();
    let pm = PartitionManager::start(raft_config(dir.path()))
        .await
        .unwrap();
    let view = wait_view(&pm, |v| v.catalog.map.revision == 1).await;
    let mut spec = view.catalog.map.tables[&1][0].clone();
    spec.range.table = TableId(20);
    spec.range.id = PartitionId(3);
    spec.range.upper = None;
    spec.binding = "s3://bucket/foreign".into();
    spec.generation = Uuid::new_v4();
    let change = Change::BootstrapManaged {
        table: TableId(20),
        partitions: vec![spec],
        profile: view.catalog.map.profiles[&1],
    };
    let cmd = Command {
        term: view.term,
        request: Uuid::new_v4(),
        expected_revision: 1,
        change,
    };
    assert_eq!(
        pm.execute(cmd).await.unwrap(),
        Err(Rejection::InvalidRequest)
    );
    assert_eq!(pm.view().await.unwrap().catalog, view.catalog);
    pm.stop().await.unwrap();
}
