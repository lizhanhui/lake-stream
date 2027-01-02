use partition_manager::{
    InvalidConfigSnafu, PartitionManager, PartitionManagerConfig, Result, serve_dual,
};
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let path = std::env::args_os().nth(1).ok_or_else(|| {
        InvalidConfigSnafu {
            message: "usage: partition-manager <config.toml>",
        }
        .build()
    })?;
    let config: PartitionManagerConfig = toml::from_str(&std::fs::read_to_string(path)?)?;
    if config.listen.trim().is_empty()
        || config.lifecycle_listen.trim().is_empty()
        || config.listen.trim() == config.lifecycle_listen.trim()
    {
        return InvalidConfigSnafu {
            message: "partition-manager requires distinct non-empty `listen` and `lifecycle_listen` addresses",
        }
        .fail();
    }
    telemetry::init_telemetry("partition-manager", "info", "");
    let socket = TcpListener::bind(&config.listen).await?;
    let lifecycle_socket = TcpListener::bind(&config.lifecycle_listen).await?;
    let pm = Arc::new(PartitionManager::start(config).await?);
    eprintln!(
        "PM internal control endpoint: {} (lifecycle: {})",
        socket.local_addr()?,
        lifecycle_socket.local_addr()?
    );
    let done = tokio::select! {
        r = serve_dual(socket, lifecycle_socket, pm.clone()) => r,
        r = tokio::signal::ctrl_c() => r.map_err(Into::into),
    };
    pm.stop().await?;
    telemetry::shutdown_telemetry();
    done
}

#[cfg(test)]
mod tests {
    use super::*;
    use partition_manager::{MetadataBackendKind, MysqlConfig, RocksDbConfig};

    const SAMPLE: &str = include_str!("../../../conf/partition-manager.toml");

    #[test]
    fn shipped_and_omitted_rocksdb_settings_use_shared_defaults() {
        let config: PartitionManagerConfig = toml::from_str(SAMPLE).unwrap();
        assert_eq!(config.metadata_backend, MetadataBackendKind::Raft);
        assert!(config.raft_bootstrap);
        assert_eq!(config.rocksdb, RocksDbConfig::default());
        let (base, _) = SAMPLE.split_once("[rocksdb]").unwrap();
        let config: PartitionManagerConfig = toml::from_str(base).unwrap();
        assert_eq!(config.rocksdb, RocksDbConfig::default());
    }

    #[test]
    fn mysql_omitted_settings_use_shared_mysql_defaults() {
        let toml = r#"
listen = "127.0.0.1:7900"
cluster = "pm-dev"
metadata_backend = "mysql"
node_id = 1
peer_addr = "127.0.0.1:7911"
"#;
        let config: PartitionManagerConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.metadata_backend, MetadataBackendKind::Mysql);
        assert_eq!(config.mysql, MysqlConfig::default());
        assert_eq!(config.lease_ms, 3000);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raft_validates_and_applies_partial_rocksdb_settings() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let logs = dir.path().join("logs");
        let (base, _) = SAMPLE.split_once("[rocksdb]").unwrap();
        let mut config: PartitionManagerConfig = toml::from_str(&format!(
            "{base}[rocksdb]\nwrite_buffer_size_bytes = 4194304\nblock_size_bytes = 0\ndb_log_dir = '{}'\n",
            logs.display()
        ))
        .unwrap();
        config.raft.raft_data_dir = data.to_string_lossy().to_string();
        config.raft.raft_peers[0].raft_addr = "127.0.0.1:0".into();
        let err = PartitionManager::start(config.clone())
            .await
            .err()
            .expect("zero block size must fail");
        assert!(err.to_string().contains("rocksdb.block_size_bytes"));
        assert!(!data.exists() && !logs.exists());

        config.rocksdb.block_size_bytes = 8192;
        let pm = PartitionManager::start(config).await.unwrap();
        assert!(logs.read_dir().unwrap().next().is_some());
        let options = data
            .read_dir()
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("OPTIONS-")
            })
            .unwrap();
        let saved = std::fs::read_to_string(options).unwrap();
        assert!(
            saved
                .lines()
                .any(|line| line.trim() == "write_buffer_size=4194304")
        );
        assert!(saved.lines().any(|line| line.trim() == "block_size=8192"));
        pm.stop().await.unwrap();
    }
}
