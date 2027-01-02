use std::time::Duration;

use common::config::FailoverConfig;
use partition_api::control::{Change, PartitionSpec};
use partition_api::{PartitionId, RangePartition, TableId};
use partition_client::{Key, Mutation};
use partition_server::WalStorageClass;
use serial_test::serial;
use tokio::net::TcpListener;
use uuid::Uuid;

use super::fixtures::{
    PsBrokerConfig, start_en_pair, start_failover_pm, start_isolated_raft_sm, start_ps_broker,
};
use super::pm_exec;
use crate::helpers::ensure_test_ps_rpc_key;
use crate::support::wait_for_grants;

/// End-to-end CLI verification: when automatic failover criteria are not met
/// (`managed_failover = false` legacy generation + dead PS-1), an operator uses
/// `lsctl partition status`, `lsctl partition failover --mode external --wait`,
/// `lsctl partition set-managed`, and `lsctl partition register-server` to restore KV service.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn lsctl_manual_failover_restores_kv_service_when_auto_criteria_unmet() {
    ensure_test_ps_rpc_key();

    let tmp = tempfile::tempdir().unwrap();
    let kv_dir = tmp.path().join("kv-range-1");
    std::fs::create_dir_all(&kv_dir).unwrap();

    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "lsctl", true).await;
    let (pm, pm_addr) = start_failover_pm(
        tmp.path(),
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 800,
            grant_expiry_wait_ms: 1_000,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 300,
        },
        vec![],
    )
    .await;

    let ps1_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps2_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    pm_exec(
        &pm,
        Change::Bootstrap {
            table: TableId(1),
            partitions: vec![PartitionSpec {
                range: RangePartition {
                    id: PartitionId(1),
                    table: TableId(1),
                    lower: None,
                    upper: None,
                },
                generation: Uuid::new_v4(),
                binding: url::Url::from_directory_path(&kv_dir).unwrap().to_string(),
                managed_failover: false, // Automatic failover blocked!
            }],
        },
    )
    .await;

    let ctx1 = start_ps_broker(PsBrokerConfig {
        broker_id: 1,
        ps_listener: ps1_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    })
    .await;
    let ctx2 = start_ps_broker(PsBrokerConfig {
        broker_id: 2,
        ps_listener: ps2_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-b",
    })
    .await;
    let ps1 = ctx1.partition_identity().clone();
    let ps2 = ctx2.partition_identity().clone();

    // Exercise `lsctl partition register-server` for an external standby registration!
    let lsctl = env!("CARGO_BIN_EXE_lsctl");
    let standby_inc = Uuid::new_v4();
    let reg_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm.lifecycle_addr,
            "-o",
            "json",
            "partition",
            "register-server",
            "99",
            "127.0.0.1:19999",
            "--incarnation",
            &standby_inc.to_string(),
        ])
        .output()
        .await
        .expect("run lsctl register-server");
    assert!(
        reg_out.status.success(),
        "lsctl register-server failed: {}",
        String::from_utf8_lossy(&reg_out.stderr)
    );

    pm_exec(
        &pm,
        Change::Assign {
            partition: PartitionId(1),
            expected_epoch: 0,
            server_id: ps1.id,
            incarnation: ps1.incarnation,
        },
    )
    .await;

    wait_for_grants(&ctx1, &[(1, 1)]).await;
    let k = Key::new(TableId(1), 1, "manual-key", "r");
    let rev1 = ctx1
        .kv
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "saved-before-crash")],
        )
        .await
        .unwrap();

    // Stop PS-1 -> because managed_failover = false, automatic failover MUST refuse!
    ctx1.stop().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while pm.failover_metrics().await["blocked_legacy_total"]
        .as_u64()
        .unwrap_or(0)
        == 0
    {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Operator inspects status via `lsctl partition status` (both table and json).
    let status_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm.lifecycle_addr,
            "-o",
            "json",
            "partition",
            "status",
        ])
        .output()
        .await
        .expect("run lsctl partition status");
    assert!(
        status_out.status.success(),
        "lsctl status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(
        status_json["catalog"]["map"]["routes"]["1"]["server_id"],
        ps1.id
    );

    // Operator executes one-command manual failover to PS-2 with isolation evidence and --wait!
    let target_id = ps2.id.to_string();
    let fo_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm.lifecycle_addr,
            "-o",
            "json",
            "partition",
            "failover",
            "1",
            "--target",
            &target_id,
            "--mode",
            "external",
            "--wal-evidence",
            "PS-1 process stopped and isolated",
            "--manifest-evidence",
            "PS-1 stopped; exclusive local prefix",
            "--wait",
            "--timeout",
            "20",
        ])
        .output()
        .await
        .expect("run lsctl partition failover");
    assert!(
        fo_out.status.success(),
        "lsctl failover failed: stdout={} stderr={}",
        String::from_utf8_lossy(&fo_out.stdout),
        String::from_utf8_lossy(&fo_out.stderr)
    );
    let fo_json: serde_json::Value = serde_json::from_slice(&fo_out.stdout).unwrap();
    assert_eq!(fo_json["action"], "failover-external");
    assert_eq!(fo_json["target_server_id"], ps2.id);
    assert_eq!(fo_json["target_epoch"], 2);
    assert_eq!(fo_json["waited_ready"], true);

    wait_for_grants(&ctx2, &[(1, 2)]).await;

    // Verify KV service is fully restored on PS-2 with 100% of acknowledged writes intact!
    let kv2 = &ctx2.kv;
    let got = kv2.get(&k).await.unwrap().unwrap();
    assert_eq!(got.value.as_ref(), b"saved-before-crash");
    assert_eq!(got.revision, rev1);
    let rev2 = kv2
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "restored-by-lsctl")],
        )
        .await
        .unwrap();
    assert!(rev2 > rev1);

    // Operator can also enroll the restored range for automatic failover via `lsctl partition set-managed`!
    let enroll_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm.lifecycle_addr,
            "partition",
            "set-managed",
            "1",
            "true",
        ])
        .output()
        .await
        .expect("run lsctl set-managed");
    assert!(
        enroll_out.status.success(),
        "lsctl set-managed failed: {}",
        String::from_utf8_lossy(&enroll_out.stderr)
    );
    assert!(pm.view().await.catalog.map.tables[&1][0].managed_failover);

    ctx2.stop().await;
    pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}
