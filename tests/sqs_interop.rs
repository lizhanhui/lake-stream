//! Ordinary run: cargo test --locked --features fault-injection --test sqs_interop
//! Distributed run (Linux): build `partition-manager` in the same profile first,
//! then run the test with -- --ignored --nocapture in a loopback-only network
//! namespace with a disposable MySQL database. Requires strace, openssl, python3 and tests/sqs/sdk's Boto3 pins.

#[path = "sqs/delivery.rs"]
mod delivery;
#[path = "sqs/helpers.rs"]
mod helpers;
#[path = "sqs/lifecycle.rs"]
mod lifecycle;
#[path = "sqs/recovery.rs"]
mod recovery;
#[path = "support/mod.rs"]
mod support;

use std::fs;
use std::path::Path;
use tokio::process::Command;

use helpers::Cluster;

#[test]
fn queue_storage_is_independent_of_the_broker_topic_path() {
    fn check(path: &Path) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                check(&path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let text = fs::read_to_string(&path).unwrap();
                for word in text
                    .lines()
                    .filter(|line| !line.trim_start().starts_with("//"))
                    .flat_map(|line| line.split(|c: char| !c.is_alphanumeric() && c != '_'))
                {
                    assert!(
                        !matches!(
                            word,
                            "BrokerContext"
                                | "BrokerRegistry"
                                | "BrokerMetadataStore"
                                | "TopicCatalog"
                                | "PublishRouter"
                                | "mesh"
                                | "sqlx"
                                | "mysql_async"
                                | "refinery"
                        ),
                        "{word} in {}",
                        path.display()
                    );
                }
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("components/protocol-sqs");
    check(&root.join("src/queue"));
}

#[tokio::test]
async fn broker_has_no_standalone_roles() {
    let result = Command::new(env!("CARGO_BIN_EXE_broker"))
        .arg("--help")
        .output()
        .await
        .unwrap();
    assert!(result.status.success());
    let help = String::from_utf8(result.stdout).unwrap();
    assert!(help.contains("--config"));
    assert!(!help.contains("--sqs-only") && !help.contains("--partition-host-only"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Linux isolated network, partition-manager binary, strace, openssl and Boto3 required"]
async fn distributed_tls_sdk_and_cold_recovery() {
    if helpers::trace_isolated_run("distributed_tls_sdk_and_cold_recovery").await {
        return;
    }
    let mut cluster = Cluster::start().await;
    cluster.sdk_smoke().await;
    lifecycle::exercise(&cluster).await;
    delivery::exercise(&cluster).await;
    recovery::exercise(&mut cluster).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "P9: isolated Linux network, PM binary, strace, openssl and pinned JSON Boto3"]
async fn distributed_sqs_qualification() {
    if helpers::trace_isolated_run("distributed_sqs_qualification").await {
        return;
    }
    let mut cluster = Cluster::start().await;
    cluster.qualify().await;
    cluster.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated MySQL, PM, journaled ENs and Boto3 required"]
async fn unified_broker_isolates_queues_across_restart() {
    if helpers::trace_isolated_run("unified_broker_isolates_queues_across_restart").await {
        return;
    }
    let mut cluster = Cluster::single_broker().await;
    cluster.check_isolation("before").await;
    cluster.stop().await;
    cluster.reopen().await;
    cluster.check_isolation("after").await;
    cluster.graceful_shutdown().await;
}
