use std::time::{Duration, UNIX_EPOCH};

use broker_kv::control::{PartitionSpec, Server};
use broker_kv::{Assignment, PartitionId, RangePartition, TableId};
use clap::Parser;
use uuid::Uuid;

use super::*;
use crate::Args;

#[test]
fn explicit_roles_require_config_and_exclude_one_another() {
    let args = Args::try_parse_from(["lake-broker"]).unwrap();
    assert!(!args.sqs_only && !args.partition_host_only);
    for role in ["--sqs-only", "--partition-host-only"] {
        assert!(Args::try_parse_from(["lake-broker", role]).is_err());
        assert!(Args::try_parse_from(["lake-broker", role, "--config", "runtime.toml"]).is_ok());
    }
    assert!(
        Args::try_parse_from([
            "lake-broker",
            "--sqs-only",
            "--partition-host-only",
            "-c",
            "x"
        ])
        .is_err()
    );
}

const HOST: &str = r#"
cluster_id = "example"
sm_addrs = ["127.0.0.1:7901"]
health_listen = "127.0.0.1:7902"
[partition]
managers = { cluster = "example", endpoints = ["127.0.0.1:7903"] }
rpc_key_env = "RPC_KEY_ENV"
timeout_ms = 5000
[partition.host]
server = { id = 1, incarnation = "cafebabe-ccdd-4141-a4a4-123456789012", endpoint = "127.0.0.1:7904" }
listen = "127.0.0.1:7904"
partitions = [{id = 1, mode = "create"}]
replication_factor = 3
max_in_flight = 4
keepalive_ms = 5000
concurrency = 16
"#;

#[test]
fn host_only_accepts_pending_bootstrap_without_sqs_or_legacy_config() {
    let cfg: SqsRuntimeConfig = toml::from_str(HOST).unwrap();
    cfg.validate(Role::Host).unwrap();
    assert!(cfg.validate(Role::Sqs).is_err());
    assert!(toml::from_str::<SqsRuntimeConfig>(&format!("kafka_port = 9092\n{HOST}")).is_err());
    for bad in [
        HOST.replace("cluster = \"example\"", "cluster = \"other\""),
        HOST.replace("7902", "0"),
        HOST.replace("7902", "7904"),
        HOST.replace("replication_factor = 3", "replication_factor = 1"),
        format!("{HOST}storage_class = \"memory\"\n"),
        format!("provision = true\n{HOST}"),
    ] {
        let cfg: SqsRuntimeConfig = toml::from_str(&bad).unwrap();
        assert!(cfg.validate(Role::Host).is_err());
    }
}

#[test]
fn rpc_key_cannot_be_reused_as_a_retired_token_key() {
    let text = include_str!("../../../conf/lake-sqs.toml");
    for field in ["previous_receipt_key_envs", "previous_pagination_key_envs"] {
        let mut cfg: SqsRuntimeConfig = toml::from_str(text).unwrap();
        let rpc = cfg.partition.as_ref().unwrap().rpc_key_env.clone();
        let sqs = cfg.sqs.as_mut().unwrap();
        if field == "previous_receipt_key_envs" {
            sqs.previous_receipt_key_envs.push(rpc);
        } else {
            sqs.previous_pagination_key_envs.push(rpc);
        }
        assert!(cfg.validate(Role::Sqs).is_err());
    }
}

#[test]
fn coverage_requires_contiguous_published_ranges_with_current_identity() {
    let mut map = PartitionMap::default();
    assert!(probe_keys(&map, 20).is_err());
    let server = Server {
        id: 11,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:9411".into(),
    };
    map.servers.insert(server.id, server.clone());
    let split = PartitionKey::new(0x5351, "");
    for (id, lower, upper) in [
        (1, None, Some(split.clone())),
        (2, Some(split.clone()), None),
    ] {
        let range = RangePartition {
            id: PartitionId(id),
            table: TableId(20),
            lower,
            upper,
        };
        let generation = Uuid::new_v4();
        let spec = PartitionSpec {
            range: range.clone(),
            generation,
            binding: format!("test-{id}"),
            managed_failover: true,
        };
        map.tables.entry(20).or_default().push(spec);
        let route = Assignment {
            range,
            generation,
            epoch: 1,
            server_id: server.id,
            incarnation: server.incarnation,
        };
        map.routes.insert(id, route);
    }
    assert_eq!(
        probe_keys(&map, 20).unwrap(),
        [PartitionKey::new(0, ""), split]
    );
    let mut gap = map.clone();
    gap.tables.get_mut(&20).unwrap()[1].range.lower = Some(PartitionKey::new(0x5352, ""));
    gap.routes.get_mut(&2).unwrap().range.lower = Some(PartitionKey::new(0x5352, ""));
    assert!(probe_keys(&gap, 20).is_err());
    let mut stale = map.clone();
    stale.routes.get_mut(&1).unwrap().generation = Uuid::new_v4();
    assert!(probe_keys(&stale, 20).is_err());
    map.routes.remove(&2);
    assert!(probe_keys(&map, 20).is_err());
}

#[test]
fn clock_guard_rejects_forward_and_backward_jumps() {
    let base = UNIX_EPOCH + Duration::from_secs(1000);
    let elapsed = Duration::from_secs(1);
    let now = base + elapsed;
    assert!(clock_ok(base, elapsed, now + Duration::from_millis(250)));
    assert!(!clock_ok(base, elapsed, now + Duration::from_millis(251)));
    assert!(!clock_ok(base, elapsed, now - Duration::from_millis(251)));
}

const LOCAL: &str = r#"
cluster_id = "example"
sm_addrs = ["127.0.0.1:7901"]
health_listen = "127.0.0.1:7902"
[local_kv]
range = { id = 1, table = 20 }
mode = "open"
object_store_url = "file:///tmp/sqs-test"
generation = "cafebabe-ccdd-4141-a4a4-123456789012"
replication_factor = 3
max_in_flight = 4
keepalive_ms = 5000
[sqs]
listen = "127.0.0.1:9324"
origin = "http://127.0.0.1:9324"
region = "us-east-1"
acknowledge_no_sse = true
development_http = true
receipt_key_env = "RECEIPT_KEY"
pagination_key_env = "PAGINATION_KEY"
[[sqs.identities]]
account = "123456789012"
principal = "reader"
access_key_env = "ACCESS_KEY"
secret_key_env = "SECRET_KEY"
queue_prefix = ""
actions = ["ListQueues"]
"#;

#[test]
fn local_requires_full_table_and_explicit_sqs_listener() {
    let cfg: SqsRuntimeConfig = toml::from_str(LOCAL).unwrap();
    cfg.validate(Role::Sqs).unwrap();
    assert!(cfg.validate(Role::Host).is_err());
    for bad in [
        LOCAL.replace("table = 20", "table = 1"),
        LOCAL.replace(
            "table = 20",
            "table = 20, upper = { namespace = 5, key = [] }",
        ),
        LOCAL.replace("9324", "0"),
        LOCAL.replace("7902", "9324"),
        LOCAL.replace("mode = \"open\"", "mode = \"create\""),
    ] {
        let cfg: SqsRuntimeConfig = toml::from_str(&bad).unwrap();
        assert!(cfg.validate(Role::Sqs).is_err());
    }
}

#[tokio::test]
async fn liveness_is_independent_of_readiness_on_admin_listener() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let health = Arc::new(Health::default());
    let stop = CancellationToken::new();
    let server = tokio::spawn(health.clone().serve(listener, stop.clone()));
    let request = async |path: &str| {
        let mut io = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        io.write_all(req.as_bytes()).await.unwrap();
        let mut response = String::new();
        io.read_to_string(&mut response).await.unwrap();
        response
    };
    assert!(request("/healthz").await.starts_with("HTTP/1.1 200"));
    assert!(request("/readyz").await.starts_with("HTTP/1.1 503"));
    health.set_ready(true);
    assert!(request("/readyz").await.starts_with("HTTP/1.1 200"));
    assert!(
        request("/metrics")
            .await
            .contains("lake_partition_runtime_ready 1")
    );
    assert!(request("/").await.starts_with("HTTP/1.1 404"));
    health.set_ready(false);
    assert!(request("/readyz").await.starts_with("HTTP/1.1 503"));
    stop.cancel();
    server.await.unwrap();
}
