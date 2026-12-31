//! Ordinary run: cargo test --locked --features fault-injection --test sqs_interop
//! Distributed run (Linux): build `partition-manager` in the same profile first,
//! then run the test with -- --ignored --nocapture in a loopback-only network
//! namespace. Requires strace, openssl, python3 and tests/sqs/sdk's Boto3 pins.

#[path = "sqs/delivery.rs"]
mod delivery;
#[path = "sqs/helpers.rs"]
mod helpers;
#[path = "sqs/lifecycle.rs"]
mod lifecycle;
#[path = "sqs/recovery.rs"]
mod recovery;

use std::fs;
use std::path::Path;
use std::time::Duration;

use tempfile::TempDir;
use tokio::process::Command;
use tokio::time::timeout;

use helpers::Cluster;

#[test]
fn sqs_adapter_is_independent_of_full_broker_and_sql() {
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
    let manifest: toml::Table =
        toml::from_str(&fs::read_to_string(root.join("Cargo.toml")).unwrap()).unwrap();
    for (name, spec) in manifest["dependencies"].as_table().unwrap() {
        let package = spec
            .get("package")
            .and_then(toml::Value::as_str)
            .unwrap_or(name);
        assert!(
            !matches!(
                package,
                "sqlx" | "mysql" | "mysql_async" | "refinery" | "broker-core"
            ),
            "direct dependency: {package}"
        );
    }
    check(&root.join("src"));
}

#[tokio::test]
async fn standalone_modes_reject_legacy_config_before_connecting() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("invalid.toml");
    let cluster = Cluster::new("https://127.0.0.1:9324".into());
    let base = cluster.base("127.0.0.1:9325".parse().unwrap(), false);
    for (mode, field) in [
        ("--sqs-only", "kafka_port"),
        ("--partition-host-only", "mysql_port"),
    ] {
        fs::write(&path, format!("{field} = 1\n{base}")).unwrap();
        let result = timeout(
            Duration::from_secs(5),
            Command::new(env!("CARGO_BIN_EXE_lake-broker"))
                .env_clear()
                .args([mode, "--config"])
                .arg(&path)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("legacy startup attempted")
        .unwrap();
        let err = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success()
                && err.contains("invalid standalone runtime TOML")
                && !err.contains(field),
            "{mode}: {err}"
        );
    }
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
