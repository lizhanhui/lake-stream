use super::{
    ExtentNodeConfig, MetadataBackendKind, MysqlConfig, ObjectStorageConfig,
    PartitionManagerConfig, RocksDbCompression, RocksDbConfig, RocksDbLogLevel, RocksDbStatsLevel,
    StreamManagerConfig, metadata::parse_raft_peers_env,
};

#[test]
fn extent_node_config_flattens_object_storage_toml() {
    let toml_str = r#"
        node_id = "en-1"
        s3_bucket = "test-bucket"
        s3_namespace = "prod"
        s3_compression = "lz4"
        s3_path_style = true
        s3_flush_concurrency = 8
    "#;
    let cfg: ExtentNodeConfig = toml::from_str(toml_str).expect("parse extent node toml");
    assert_eq!(cfg.object_storage.s3_bucket, "test-bucket");
    assert_eq!(
        cfg.object_storage.effective_url().as_deref(),
        Some("s3://test-bucket")
    );
    assert_eq!(cfg.object_storage.s3_namespace, "prod");
    assert_eq!(cfg.object_storage.s3_compression, "lz4");
    assert!(cfg.object_storage.s3_path_style);
    assert_eq!(cfg.object_storage.s3_flush_concurrency, 8);
    assert_eq!(ObjectStorageConfig::default().effective_url(), None);
}

#[test]
fn stream_manager_config_debug_redacts_mysql_password() {
    let cfg = StreamManagerConfig {
        mysql: MysqlConfig {
            mysql_username: "prod_user".to_string(),
            mysql_password: "super-secret-password-999".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let rendered = format!("{cfg:?}");
    assert!(
        !rendered.contains("super-secret-password-999"),
        "Debug output must never disclose mysql_password: {rendered}"
    );
    assert!(rendered.contains("<redacted>"));
}

#[test]
fn stream_manager_config_mysql_url_percent_encodes_oceanbase_tenant_user() {
    let cfg = StreamManagerConfig {
        mysql: MysqlConfig {
            mysql_username: "root@test".to_string(),
            mysql_password: "p@ss:w/rd#1".to_string(),
            mysql_host: "127.0.0.1".to_string(),
            mysql_port: 3306,
            mysql_database: "lake_stream".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let url = cfg.mysql_url();
    assert_eq!(
        url,
        "mysql://root%40test:p%40ss%3Aw%2Frd%231@127.0.0.1:3306/lake_stream"
    );
    let opts: sqlx::mysql::MySqlConnectOptions = url
        .parse()
        .expect("percent-encoded OceanBase tenant URL must parse in sqlx");
    assert_eq!(opts.get_username(), "root@test");
    assert_eq!(opts.get_database(), Some("lake_stream"));
}

#[test]
fn stream_manager_config_parses_raft_backend_and_peers() {
    let toml_str = r#"
        metadata_backend = "raft"
        raft_node_id = 2
        raft_port = 19802
        raft_data_dir = "/tmp/sm-raft-2"
        [[raft_peers]]
        node_id = 1
        raft_addr = "10.0.0.1:19802"
        rpc_addr = "10.0.0.1:9800"
        [[raft_peers]]
        node_id = 2
        raft_addr = "10.0.0.2:19802"
        rpc_addr = "10.0.0.2:9800"
    "#;
    let cfg: StreamManagerConfig = toml::from_str(toml_str).expect("parse raft config");
    assert_eq!(cfg.metadata_backend, MetadataBackendKind::Raft);
    assert_eq!(cfg.raft.raft_node_id, 2);
    assert_eq!(cfg.raft.raft_port, 19802);
    assert_eq!(cfg.raft.raft_data_dir, "/tmp/sm-raft-2");
    assert_eq!(cfg.raft.raft_peers.len(), 2);
    assert_eq!(cfg.raft.raft_peers[0].node_id, 1);
    assert_eq!(cfg.raft.raft_peers[1].rpc_addr, "10.0.0.2:9800");

    let parsed = parse_raft_peers_env("1=10.0.0.1:9802@10.0.0.1:9800,2=10.0.0.2:9802");
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].raft_addr, "10.0.0.1:9802");
    assert_eq!(parsed[0].rpc_addr, "10.0.0.1:9800");
    assert_eq!(parsed[1].rpc_addr, "");
}

#[test]
fn partition_manager_config_shares_mysql_raft_and_rocksdb_schemas() {
    let mysql_toml = r#"
        listen = "127.0.0.1:7900"
        cluster = "pm-test"
        metadata_backend = "mysql"
        node_id = 2
        peer_addr = "127.0.0.1:7912"
        mysql_password = "pm-secret-password"
    "#;
    let cfg: PartitionManagerConfig = toml::from_str(mysql_toml).expect("parse pm mysql");
    assert_eq!(cfg.metadata_backend, MetadataBackendKind::Mysql);
    assert_eq!(cfg.node_id, 2);
    assert_eq!(cfg.mysql.mysql_host, MysqlConfig::default().mysql_host);
    assert_eq!(
        cfg.mysql.mysql_database,
        MysqlConfig::default().mysql_database
    );
    assert!(!format!("{cfg:?}").contains("pm-secret-password"));
    assert!(cfg.mysql.validate().is_ok());

    let raft_toml = r#"
        listen = "127.0.0.1:7900"
        cluster = "pm-raft"
        metadata_backend = "raft"
        raft_node_id = 1
        raft_data_dir = "./pm-1"
        raft_bootstrap = true
        [[raft_peers]]
        node_id = 1
        raft_addr = "127.0.0.1:7911"
    "#;
    let cfg: PartitionManagerConfig = toml::from_str(raft_toml).expect("parse pm raft");
    assert_eq!(cfg.metadata_backend, MetadataBackendKind::Raft);
    assert!(cfg.raft_bootstrap);
    assert_eq!(cfg.raft.raft_node_id, 1);
    assert_eq!(cfg.raft.raft_peers.len(), 1);
    assert_eq!(cfg.rocksdb, RocksDbConfig::default());
}

#[test]
fn rocksdb_config_defaults_toml_parsing_and_validation() {
    let def = RocksDbConfig::default();
    assert!(def.validate().is_ok());
    assert_eq!(def.write_buffer_size_bytes, 16 * 1024 * 1024);
    assert_eq!(def.raft_log_write_buffer_size_bytes, 32 * 1024 * 1024);
    assert_eq!(def.db_write_buffer_size_bytes, 256 * 1024 * 1024);
    assert_eq!(def.block_cache_size_bytes, 256 * 1024 * 1024);
    assert_eq!(def.compression, RocksDbCompression::Lz4);
    assert_eq!(def.bottommost_compression, RocksDbCompression::Zstd);
    assert_eq!(def.log_level, RocksDbLogLevel::Info);
    assert_eq!(def.keep_log_file_num, 5);
    assert!(def.enable_statistics);
    assert_eq!(def.stats_level, RocksDbStatsLevel::ExceptDetailedTimers);

    // Partial [rocksdb] table inherits defaults for omitted fields.
    let partial_toml = r#"
        metadata_backend = "raft"
        [rocksdb]
        write_buffer_size_bytes = 8388608
        log_level = "warn"
        enable_statistics = false
        compression = "zstd"
        stats_level = "all"
    "#;
    let cfg: StreamManagerConfig = toml::from_str(partial_toml).expect("parse partial rocksdb");
    assert!(cfg.rocksdb.validate().is_ok());
    assert_eq!(cfg.rocksdb.write_buffer_size_bytes, 8 * 1024 * 1024);
    assert_eq!(
        cfg.rocksdb.raft_log_write_buffer_size_bytes,
        32 * 1024 * 1024
    );
    assert_eq!(cfg.rocksdb.log_level, RocksDbLogLevel::Warn);
    assert!(!cfg.rocksdb.enable_statistics);
    assert_eq!(cfg.rocksdb.compression, RocksDbCompression::Zstd);
    assert_eq!(cfg.rocksdb.stats_level, RocksDbStatsLevel::All);

    // Validation rejects invalid bounds.
    let mut bad = RocksDbConfig {
        write_buffer_size_bytes: 0,
        ..Default::default()
    };
    assert!(bad.validate().is_err());

    bad = RocksDbConfig {
        min_write_buffer_number_to_merge: 5,
        max_write_buffer_number: 3,
        ..Default::default()
    };
    assert!(bad.validate().is_err());

    bad = RocksDbConfig {
        bloom_filter_bits_per_key: -1.0,
        ..Default::default()
    };
    assert!(bad.validate().is_err());

    bad = RocksDbConfig {
        keep_log_file_num: 0,
        ..Default::default()
    };
    assert!(bad.validate().is_err());

    bad = RocksDbConfig {
        max_background_jobs: 0,
        ..Default::default()
    };
    assert!(bad.validate().is_err());
}
