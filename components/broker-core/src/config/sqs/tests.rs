use super::*;

const HOST: &str = r#"
cluster_id = "example"
stream_manager_addrs = ["127.0.0.1:7901"]
health_port = 7902
mesh_port = 9093
[partition]
managers = { cluster = "example", endpoints = ["127.0.0.1:7903"] }
rpc_key_env = "RPC_KEY_ENV"
timeout_ms = 5000
[partition.host]
server = { id = 1, incarnation = "cafebabe-ccdd-4141-a4a4-123456789012", endpoint = "127.0.0.1:7904" }
listen = "127.0.0.1:7904"
replication_factor = 3
max_in_flight = 4
keepalive_ms = 5000
concurrency = 16
"#;

const SQS: &str = r#"[sqs]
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
fn config(base: &str) -> BrokerConfig {
    toml::from_str(&format!("{base}{SQS}")).unwrap()
}

#[test]
fn managed_host_needs_neither_server_identity_nor_load_modes() {
    let managed = HOST
        .lines()
        .filter(|line| !line.starts_with("server ="))
        .collect::<Vec<_>>()
        .join("\n");
    let cfg = config(&format!("{managed}\n"));
    cfg.validate_sqs().unwrap();
    let host = cfg.partition.unwrap().host.unwrap();
    assert_eq!(host.server.id, 0);
}

#[test]
fn optional_sqs_uses_shared_storage_and_dedicated_table() {
    let disabled: BrokerConfig = toml::from_str(HOST).unwrap();
    assert!(disabled.sqs.is_none());
    disabled.validate_sqs().unwrap();
    let cfg = config(HOST);
    cfg.validate_sqs().unwrap();
    assert_eq!(cfg.sqs.unwrap().table, 20);
    for bad in [
        HOST.replace("cluster = \"example\"", "cluster = \"other\""),
        HOST.replace("replication_factor = 3", "replication_factor = 2"),
        format!("{HOST}storage_class = \"memory\"\n"),
        format!("mqtt_retained_table_id = 20\n{HOST}"),
        format!("mqtt_ws_enabled = true\nmqtt_ws_port = 9324\n{HOST}"),
        HOST.replace("7904", "9324"),
        HOST.replace("RPC_KEY_ENV", "SECRET_KEY"),
        String::new(),
    ] {
        assert!(config(&bad).validate_sqs().is_err(), "{bad}");
    }
    for port in [0, 1883, 9092, 9093, 7902] {
        let mut cfg = config(HOST);
        cfg.sqs.as_mut().unwrap().listen.set_port(port);
        assert!(cfg.validate_sqs().is_err());
    }
    let mut cfg = config(HOST);
    cfg.partition.as_mut().unwrap().host = None;
    cfg.validate_sqs().unwrap();
    cfg.sqs
        .as_mut()
        .unwrap()
        .previous_receipt_key_envs
        .push("RPC_KEY_ENV".into());
    assert!(cfg.validate_sqs().is_err());
}
const LOCAL: &str = r#"
cluster_id = "example"
mqtt_port = 0
stream_manager_addrs = ["127.0.0.1:7901"]
health_port = 7902
[local_kv]
range = { id = 1, table = 20 }
mode = "open"
object_store_url = "file:///tmp/sqs-test"
generation = "cafebabe-ccdd-4141-a4a4-123456789012"
replication_factor = 3
max_in_flight = 4
keepalive_ms = 5000
"#;

#[test]
fn local_requires_full_table_and_explicit_sqs_listener() {
    let cfg = config(LOCAL);
    cfg.validate_sqs().unwrap();
    assert!(cfg.sqs.as_ref().is_some_and(|s| !s.provision));
    for bad in [
        LOCAL.replace("mqtt_port = 0", "mqtt_port = 1883"),
        LOCAL.replace("table = 20", "table = 1"),
        LOCAL.replace(
            "table = 20",
            "table = 20, upper = { namespace = 5, key = [] }",
        ),
        LOCAL.replace("7902", "9324"),
        LOCAL.replace("mode = \"open\"", "mode = \"create\""),
    ] {
        let cfg = config(&bad);
        assert!(cfg.validate_sqs().is_err());
    }
}
#[test]
fn embedded_host_rejects_static_ownership_and_modes() {
    for removed in [
        "partitions = []",
        "partitions = [{id = 1, mode = 'create'}]",
        "mode = 'open'",
    ] {
        assert!(
            toml::from_str::<BrokerConfig>(&format!("{HOST}{removed}\n")).is_err(),
            "accepted {removed}"
        );
    }
}
