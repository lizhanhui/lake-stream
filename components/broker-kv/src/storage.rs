use super::{BrokerKvStore, Error, Result, invalid, storage_error};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use serde::{Deserialize, Serialize};
use slatedb_wal::{
    ClusterClient, Config, LakeWal, StreamId,
    slatedb::{Db, admin::AdminBuilder, config::Settings},
};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

#[derive(Clone, Copy, Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub enum OpenMode {
    Create,
    Open,
}

/// Single-owner settings. The configured object prefix belongs to one shard only.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalConfig {
    pub mode: OpenMode,
    pub object_store_url: String,
    pub generation: String,
    pub shard_id: u32,
    pub shard_count: u32,
    pub replication_factor: u8,
    pub max_in_flight: usize,
    pub keepalive_ms: u64,
}

#[derive(Serialize, Deserialize, PartialEq)]
struct Binding {
    version: u8,
    cluster: String,
    generation: String,
    shard_id: u32,
    shard_count: u32,
    replication_factor: u8,
    stream_id: u32,
}

impl LocalConfig {
    fn wal_config(&self, cluster: &str) -> Result<Config> {
        if cluster.is_empty()
            || self.shard_id >= self.shard_count
            || self.replication_factor == 0
            || !(1..=5).contains(&self.max_in_flight)
            || self.keepalive_ms == 0
        {
            return Err(invalid("invalid cluster, shard or WAL parameters"));
        }
        let generation =
            Uuid::parse_str(&self.generation).map_err(|_| invalid("generation must be a UUID"))?;
        if generation.is_nil() || generation.to_string() != self.generation {
            return Err(invalid("use a nonzero canonical UUID"));
        }
        let mut wal = Config::new(
            format!("broker-kv-{}-{generation}", self.shard_id),
            generation.as_u128(),
        );
        wal.replication_factor = self.replication_factor;
        wal.max_in_flight = self.max_in_flight;
        wal.producer_keepalive = Duration::from_millis(self.keepalive_ms);
        Ok(wal)
    }
    fn binding(&self, cluster: &str, id: u32) -> Binding {
        Binding {
            version: 1,
            cluster: cluster.to_owned(),
            generation: self.generation.clone(),
            shard_id: self.shard_id,
            shard_count: self.shard_count,
            replication_factor: self.replication_factor,
            stream_id: id,
        }
    }
}

impl BrokerKvStore {
    /// The caller must isolate prior owners before either provisioning or reopening.
    pub async fn start(
        config: &LocalConfig,
        cluster: &str,
        client: Arc<ClusterClient>,
    ) -> Result<Self> {
        let wal_config = config.wal_config(cluster)?;
        let url = url::Url::parse(&config.object_store_url)
            .map_err(|_| invalid("invalid object store URL"))?;
        if !matches!(url.scheme(), "file" | "s3" | "gs" | "az")
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(invalid(
                "use a persistent store and credentials outside the URL",
            ));
        }
        let (store, prefix) = object_store::parse_url(&url).map_err(storage_error)?;
        if prefix.as_ref().is_empty() {
            return Err(invalid("a dedicated object prefix is required"));
        }
        let store: Arc<dyn ObjectStore> = store.into();
        let root = prefix.join("broker-kv-v1");
        let binding_path = root.clone().join("binding.json");
        let db_path = root.clone().join("db");
        let admin = AdminBuilder::new(db_path.clone(), store.clone()).build();
        let exists = admin
            .read_manifest(None)
            .await
            .map_err(storage_error)?
            .is_some();
        let wal = match config.mode {
            OpenMode::Create => {
                if exists {
                    return Err(invalid("database already exists; use open"));
                }
                // Claim the prefix before provisioning. Never adopt an orphaned stream.
                put_new(
                    &store,
                    &root.join("provisioning.json"),
                    &config.binding(cluster, 0),
                )
                .await?;
                let wal = LakeWal::create(client, wal_config)
                    .await
                    .map_err(storage_error)?;
                put_new(
                    &store,
                    &binding_path,
                    &config.binding(cluster, wal.stream_id().0),
                )
                .await?;
                wal
            }
            OpenMode::Open => {
                if !exists {
                    return Err(invalid("missing database manifest; reconcile provisioning"));
                }
                let raw = store
                    .get(&binding_path)
                    .await
                    .map_err(storage_error)?
                    .bytes()
                    .await
                    .map_err(storage_error)?;
                let binding: Binding =
                    serde_json::from_slice(&raw).map_err(|_| Error::Corrupt {
                        reason: "invalid shard binding",
                    })?;
                if binding != config.binding(cluster, binding.stream_id) {
                    return Err(invalid("shard binding mismatch"));
                }
                LakeWal::open(client, wal_config, StreamId(binding.stream_id))
                    .await
                    .map_err(storage_error)?
            }
        };
        let settings = Settings {
            garbage_collector_options: None,
            flush_interval: None,
            ..Settings::default()
        };
        let db = Db::builder(db_path, store)
            .with_settings(settings)
            .with_wal_writer(Box::new(wal))
            .build()
            .await
            .map_err(storage_error)?;
        Self::from_db(db, config.shard_id, config.shard_count).await
    }
}
async fn put_new(store: &Arc<dyn ObjectStore>, key: &Path, binding: &Binding) -> Result<()> {
    let data = serde_json::to_vec(binding).map_err(storage_error)?;
    store
        .put_opts(key, data.into(), PutMode::Create.into())
        .await
        .map_err(storage_error)?;
    Ok(())
}
