use super::{PartitionStore, Result, invalid, storage_error};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use partition_api::{CorruptSnafu, RangePartition, control::Recovery, ordered};
use serde::{Deserialize, Serialize};
use slatedb_wal::{
    ClusterClient, Config, LakeWal, StorageClass, StreamId,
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

/// LakeStream storage class used for a range's private SlateDB WAL stream.
///
/// `JournalS3` (default) waits for primary local journal sync + secondary quorum.
/// `S3` and `Memory` acknowledge replicated ExtentNode RAM before background S3 flush
/// (volatile against simultaneous power loss of all replicas).
#[derive(Clone, Copy, Deserialize, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WalStorageClass {
    #[default]
    JournalS3,
    S3,
    Memory,
}

impl WalStorageClass {
    pub fn as_storage_class(self) -> StorageClass {
        match self {
            Self::JournalS3 => StorageClass::JournalS3,
            Self::S3 => StorageClass::S3,
            Self::Memory => StorageClass::Memory,
        }
    }
}

/// Single-owner settings. The configured object prefix belongs to one range only.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalConfig {
    pub mode: OpenMode,
    pub object_store_url: String,
    pub generation: String,
    pub range: RangePartition,
    pub replication_factor: u8,
    pub max_in_flight: usize,
    pub keepalive_ms: u64,
    #[serde(default)]
    pub storage_class: WalStorageClass,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u8,
    cluster: String,
    generation: String,
    range: RangePartition,
    replication_factor: u8,
    storage_class: u8,
    stream_id: u32,
}

impl LocalConfig {
    pub fn stream_name(&self) -> String {
        format!("partition-{}-{}", self.range.id.0, self.generation)
    }

    fn wal_config(&self, cluster: &str) -> Result<Config> {
        self.range.validate()?;
        if cluster.is_empty()
            || self.replication_factor == 0
            || !(1..=5).contains(&self.max_in_flight)
            || self.keepalive_ms == 0
        {
            return Err(invalid("invalid cluster or WAL parameters"));
        }
        let generation =
            Uuid::parse_str(&self.generation).map_err(|_| invalid("generation must be a UUID"))?;
        if generation.is_nil() || generation.to_string() != self.generation {
            return Err(invalid("use a nonzero canonical UUID"));
        }
        let mut wal = Config::new(self.stream_name(), generation.as_u128());
        wal.replication_factor = self.replication_factor;
        wal.storage_class = self.storage_class.as_storage_class();
        wal.allow_volatile = !wal.storage_class.uses_journal();
        wal.max_in_flight = self.max_in_flight;
        wal.producer_keepalive = Duration::from_millis(self.keepalive_ms);
        Ok(wal)
    }
    fn binding(&self, cluster: &str, id: u32) -> Binding {
        Binding {
            version: ordered::VERSION,
            cluster: cluster.to_owned(),
            generation: self.generation.clone(),
            range: self.range.clone(),
            replication_factor: self.replication_factor,
            storage_class: self.storage_class.as_storage_class().as_u8(),
            stream_id: id,
        }
    }
}

impl PartitionStore {
    /// The caller must isolate prior owners before either provisioning or reopening.
    pub async fn start(
        config: &LocalConfig,
        cluster: &str,
        client: Arc<ClusterClient>,
    ) -> Result<Self> {
        Ok(Self::load(config, cluster, client, false).await?.0)
    }

    pub(crate) async fn load(
        config: &LocalConfig,
        cluster: &str,
        client: Arc<ClusterClient>,
        recover: bool,
    ) -> Result<(Self, Option<Recovery>)> {
        let load_started = std::time::Instant::now();
        if recover && !matches!(config.mode, OpenMode::Open) {
            return Err(invalid("transfer requires an existing range"));
        }
        let mut boundary = None;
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
        let root = prefix.join("partition");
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
                let binding: Binding = serde_json::from_slice(&raw).map_err(|_| {
                    CorruptSnafu {
                        reason: "invalid partition binding",
                    }
                    .build()
                })?;
                if binding != config.binding(cluster, binding.stream_id) {
                    return Err(invalid("partition binding mismatch"));
                }
                let stream = StreamId(binding.stream_id);
                if recover {
                    if client
                        .describe_stream_by_name(&config.stream_name())
                        .await
                        .map_err(storage_error)?
                        != stream
                    {
                        return Err(invalid("recovery stream identity mismatch"));
                    }
                    let (previous, current, end) = client
                        .seal_for_recovery(stream)
                        .await
                        .map_err(storage_error)?;
                    if end.0 == 0 {
                        return Err(invalid("empty recovery WAL"));
                    }
                    boundary = Some(Recovery {
                        stream_id: stream.0,
                        previous_epoch: previous.0,
                        sealed_epoch: current.0,
                        committed_end: end.0,
                        revision: 0,
                    });
                }
                LakeWal::open(client, wal_config, stream)
                    .await
                    .map_err(storage_error)?
                    .with_recovery_floor(boundary.as_ref().map_or(0, |b| b.committed_end))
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
        // The WAL initializer verifies the manifest and replays the committed
        // prefix through its own fence before Db::build returns.
        let store = Self::from_db(db, config.range.clone()).await?;
        let recovery_ms = load_started.elapsed().as_millis() as u64;
        let wal_end = boundary.as_ref().map_or(0, |b| b.committed_end);
        store.record_recovery_stats(recovery_ms, wal_end);
        if let Some(report) = boundary.as_mut() {
            report.revision = store.revision().await;
        }
        Ok((store, boundary))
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
