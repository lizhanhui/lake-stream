use super::*;

const BASE: &str = r#"
cluster_id = "example"
stream_manager_addrs = ["127.0.0.1:7901"]
health_port = 7902
mesh_port = 9093
[partition]
manager_addrs = ["127.0.0.1:7903"]
lifecycle_manager_addrs = ["127.0.0.1:7905"]
port = 7904
rpc_key_env = "RPC_KEY_ENV"
timeout_ms = 5000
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
fn minimal_partition_config_defaults_wal_and_tuning_for_all_listener_modes() {
    for listeners in [
        "",
        "kafka_port = 0\nmqtt_port = 0\n",
        "mqtt_port = 0\n",
        "kafka_port = 0\n",
    ] {
        let cfg: BrokerConfig = toml::from_str(&format!("{listeners}{BASE}")).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.partition.storage_class, WalStorageClass::JournalS3);
        assert_eq!(cfg.partition.replication_factor, 3);
        assert_eq!(cfg.partition.port, 7904);
    }
}

#[test]
fn common_validation_rejects_missing_pm_and_port_collisions_without_sqs() {
    for bad in [
        BASE.replace("manager_addrs = [\"127.0.0.1:7903\"]", "manager_addrs = []"),
        BASE.replace(
            "lifecycle_manager_addrs = [\"127.0.0.1:7905\"]",
            "lifecycle_manager_addrs = []",
        ),
        BASE.replace(
            "lifecycle_manager_addrs = [\"127.0.0.1:7905\"]",
            "lifecycle_manager_addrs = [\"127.0.0.1:7903\"]",
        ),
        BASE.replace("port = 7904", "port = 0"),
        BASE.replace("port = 7904", "port = 9092"),
        BASE.replace("port = 7904", "port = 1883"),
        BASE.replace("port = 7904", "port = 9093"),
        BASE.replace("port = 7904", "port = 7902"),
        BASE.replace("rpc_key_env = \"RPC_KEY_ENV\"", "rpc_key_env = \"\""),
        BASE.replace("cluster_id = \"example\"", "cluster_id = \"\""),
        format!("{BASE}storage_class = \"memory\"\n"),
        format!("{BASE}replication_factor = 0\n"),
        format!("{BASE}max_in_flight = 0\n"),
        format!("{BASE}keepalive_ms = 0\n"),
        format!("{BASE}concurrency = 0\n"),
        format!("{BASE}receipt_ttl_ms = 1000\n"),
        format!("{BASE}slatedb.l0_sst_size_bytes = 1024\n"),
        format!("{BASE}slatedb.max_wal_flushes_before_l0_flush = 10\n"),
        format!("{BASE}slatedb.l0_max_ssts = 8\nslatedb.l0_max_ssts_per_key = 9\n"),
        format!("{BASE}slatedb.l0_flush_parallelism = 0\n"),
        format!("{BASE}slatedb.max_unflushed_bytes = 1048576\n"),
        format!("{BASE}slatedb.compactor_poll_interval_ms = 10\n"),
        format!("{BASE}slatedb.max_concurrent_compactions = 0\n"),
        format!("{BASE}slatedb.block_cache_bytes = 1048576\n"),
        format!("{BASE}slatedb.meta_cache_bytes = 1048576\n"),
        format!("{BASE}slatedb.cache_dir = \"\"\n"),
        format!("{BASE}slatedb.cache_dir = \"   \"\n"),
        format!("{BASE}slatedb.cache_dir = \"/tmp/foyer\"\nslatedb.disk_cache_bytes = 1048576\n"),
    ] {
        let cfg: BrokerConfig = toml::from_str(&bad).unwrap();
        assert!(cfg.validate().is_err(), "accepted invalid config:\n{bad}");
    }

    let tuned: BrokerConfig = toml::from_str(&format!(
        "{BASE}slatedb.max_wal_flushes_before_l0_flush = 65536\n\
         slatedb.l0_max_ssts = 48\n\
         slatedb.l0_max_ssts_per_key = 32\n\
         slatedb.l0_flush_parallelism = 8\n\
         slatedb.compactor_poll_interval_ms = 250\n\
         slatedb.max_concurrent_compactions = 8\n\
         slatedb.block_cache_bytes = 1073741824\n\
         slatedb.meta_cache_bytes = 268435456\n\
         slatedb.cache_dir = \"/var/lib/broker/foyer\"\n\
         slatedb.disk_cache_bytes = 8589934592\n"
    ))
    .unwrap();
    tuned.validate().unwrap();
    assert_eq!(
        tuned.partition.slatedb.max_wal_flushes_before_l0_flush,
        65536
    );
    assert_eq!(tuned.partition.slatedb.l0_max_ssts, 48);
    assert_eq!(tuned.partition.slatedb.l0_max_ssts_per_key, 32);
    assert_eq!(tuned.partition.slatedb.compactor_poll_interval_ms, 250);
    assert_eq!(
        tuned.partition.slatedb.block_cache_bytes,
        1024 * 1024 * 1024
    );
    assert_eq!(tuned.partition.slatedb.meta_cache_bytes, 256 * 1024 * 1024);
    assert_eq!(
        tuned.partition.slatedb.cache_dir.as_deref(),
        Some("/var/lib/broker/foyer")
    );
    assert_eq!(
        tuned.partition.slatedb.disk_cache_bytes,
        8 * 1024 * 1024 * 1024
    );
}

#[test]
fn optional_sqs_uses_shared_storage_and_dedicated_table() {
    let disabled: BrokerConfig = toml::from_str(BASE).unwrap();
    assert!(disabled.sqs.is_none());
    disabled.validate().unwrap();

    let cfg = config(BASE);
    cfg.validate().unwrap();
    assert_eq!(cfg.sqs.unwrap().table, 20);

    // StorageClass::S3 with RF >= 3 is also supported for durable SQS deployments.
    let s3_cfg = config(&format!("{BASE}storage_class = \"s3\"\n"));
    s3_cfg.validate().unwrap();
    assert_eq!(s3_cfg.partition.storage_class, WalStorageClass::S3);

    for bad in [
        format!("{BASE}replication_factor = 2\n"),
        format!("{BASE}storage_class = \"s3\"\nreplication_factor = 2\n"),
        format!("{BASE}storage_class = \"memory\"\n"),
        format!("mqtt_retained_table_id = 20\n{BASE}"),
        format!("mqtt_ws_enabled = true\nmqtt_ws_port = 9324\n{BASE}"),
        BASE.replace("7904", "9324"),
        BASE.replace("RPC_KEY_ENV", "SECRET_KEY"),
        String::new(),
    ] {
        assert!(config(&bad).validate().is_err(), "{bad}");
    }
    let mut bad_active = config(BASE);
    bad_active.sqs.as_mut().unwrap().max_active_requests = 4;
    assert!(bad_active.validate().is_err());
    let mut bad_outbound = config(BASE);
    bad_outbound.sqs.as_mut().unwrap().max_outbound_bytes = 1024;
    assert!(bad_outbound.validate().is_err());
    let mut tuned_sqs = config(BASE);
    tuned_sqs.sqs.as_mut().unwrap().max_active_requests = 512;
    tuned_sqs.sqs.as_mut().unwrap().max_outbound_bytes = 256 * 1024 * 1024;
    tuned_sqs.validate().unwrap();

    for port in [0, 1883, 9092, 9093, 7902, 7904] {
        let mut cfg = config(BASE);
        cfg.sqs.as_mut().unwrap().listen.set_port(port);
        assert!(cfg.validate().is_err());
    }
    let mut cfg = config(BASE);
    cfg.sqs
        .as_mut()
        .unwrap()
        .previous_receipt_key_envs
        .push("RPC_KEY_ENV".into());
    assert!(cfg.validate().is_err());
}

#[test]
fn broker_toml_rejects_obsolete_fields_and_static_ownership() {
    for removed in [
        "server = { id = 1, incarnation = 'cafebabe-ccdd-4141-a4a4-123456789012', endpoint = '127.0.0.1:7904' }",
        "listen = '127.0.0.1:7904'",
        "partitions = []",
        "partitions = [{id = 1, mode = 'create'}]",
        "mode = 'open'",
        "managers = { cluster = 'example', endpoints = ['127.0.0.1:7903'] }",
        "[partition.host]\nlisten = '127.0.0.1:7904'",
        "[unknown_section]\nmode = 'open'",
    ] {
        assert!(
            toml::from_str::<BrokerConfig>(&format!("{BASE}{removed}\n")).is_err(),
            "accepted {removed}"
        );
    }
}
