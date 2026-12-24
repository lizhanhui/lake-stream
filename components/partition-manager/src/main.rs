use partition_manager::{Config, Manager, Result, serve};
use serde::Deserialize;
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    listen: SocketAddr,
    metadata: Config,
    #[serde(default)]
    rocksdb: common::config::RocksDbConfig,
}

#[tokio::main]
async fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("usage: partition-manager <config.toml>")?;
    let settings: Settings = toml::from_str(&std::fs::read_to_string(path)?)?;
    let socket = TcpListener::bind(settings.listen).await?;
    let pm = Arc::new(Manager::start(settings.metadata, &settings.rocksdb).await?);
    eprintln!("PM internal control endpoint: {}", socket.local_addr()?);
    let done = tokio::select! {
        r=serve(socket,pm.clone())=>r,
        r=tokio::signal::ctrl_c()=>r.map_err(Into::into),
    };
    pm.stop().await?;
    done
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::config::RocksDbConfig;

    const SAMPLE: &str = include_str!("../../../conf/partition-manager.toml");

    #[test]
    fn shipped_and_omitted_rocksdb_settings_use_shared_defaults() {
        let settings: Settings = toml::from_str(SAMPLE).unwrap();
        assert!(matches!(
            settings.metadata,
            Config::Raft {
                bootstrap: true,
                ..
            }
        ));
        assert_eq!(settings.rocksdb, RocksDbConfig::default());
        let (base, _) = SAMPLE.split_once("[rocksdb]").unwrap();
        let settings: Settings = toml::from_str(base).unwrap();
        assert_eq!(settings.rocksdb, RocksDbConfig::default());
    }

    #[test]
    fn mysql_omitted_settings_align_with_stream_manager_defaults() {
        let toml = r#"
listen = "127.0.0.1:7900"
[metadata]
backend = "mysql"
cluster = "pm-dev"
node_id = 1
peer_addr = "127.0.0.1:7911"
"#;
        let settings: Settings = toml::from_str(toml).unwrap();
        let sm = common::config::StreamManagerConfig::default();
        match settings.metadata {
            Config::Mysql {
                mysql_host,
                mysql_port,
                mysql_username,
                mysql_password,
                mysql_database,
                mysql_max_connections,
                lease_ms,
                ..
            } => {
                assert_eq!(mysql_host, sm.mysql_host);
                assert_eq!(mysql_port, sm.mysql_port);
                assert_eq!(mysql_username, sm.mysql_username);
                assert_eq!(mysql_password, sm.mysql_password);
                assert_eq!(mysql_database, sm.mysql_database);
                assert_eq!(mysql_max_connections, 8);
                assert_eq!(lease_ms, 3000);
            }
            Config::Raft { .. } => unreachable!(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn raft_validates_and_applies_partial_rocksdb_settings() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let logs = dir.path().join("logs");
        let (base, _) = SAMPLE.split_once("[rocksdb]").unwrap();
        let mut settings: Settings = toml::from_str(&format!(
            "{base}[rocksdb]\nwrite_buffer_size_bytes = 4194304\nblock_size_bytes = 0\ndb_log_dir = '{}'\n",
            logs.display()
        )).unwrap();
        let Config::Raft {
            data_dir, peers, ..
        } = &mut settings.metadata
        else {
            unreachable!()
        };
        *data_dir = data.clone();
        peers[0].addr = "127.0.0.1:0".into();
        let err = Manager::start(settings.metadata.clone(), &settings.rocksdb)
            .await
            .err()
            .expect("zero block size must fail");
        assert!(err.to_string().contains("rocksdb.block_size_bytes"));
        assert!(!data.exists() && !logs.exists());

        settings.rocksdb.block_size_bytes = 8192;
        let pm = Manager::start(settings.metadata, &settings.rocksdb)
            .await
            .unwrap();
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
