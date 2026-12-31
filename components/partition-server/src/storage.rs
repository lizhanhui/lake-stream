use super::{PartitionStore, Result, invalid, storage_error};
use object_store::{Error as ObjectError, ObjectStore, ObjectStoreExt, PutMode, path::Path};
use partition_api::{
    CorruptSnafu, RangePartition, StaleRouteSnafu,
    control::{Recovery, WalFenceEvidence},
    ordered,
};
use serde::{Deserialize, Serialize};
use slatedb_wal::{
    ClusterClient, Config, LakeWal, StorageClass, StorageError, StreamId,
    slatedb::{
        CompactorBuilder, Db,
        admin::AdminBuilder,
        config::{CompactorOptions, CompressionCodec, EpochClaim, Settings},
    },
};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use uuid::Uuid;

/// Parameters for managed pre-open fencing and conditional SlateDB epoch claims.
#[derive(Clone, Debug)]
pub struct ManagedOpen {
    /// Monotonic, single-use writer token persisted by PM (`>= 1`).
    pub writer_token: u64,
    /// Minimum committed WAL offset floor carried forward by PM across retries.
    pub recovery_floor: u64,
    /// Pre-established SM WAL fence proof already recorded in PM before `Db::build`.
    pub pre_fenced: Option<WalFenceEvidence>,
}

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

/// Default per-group idempotency receipt retention TTL (1 hour).
pub const DEFAULT_RECEIPT_TTL_MS: u64 = 3_600_000;
/// Minimum allowed production receipt retention TTL (60 seconds).
pub const MIN_RECEIPT_TTL_MS: u64 = 60_000;

fn default_receipt_ttl_ms() -> u64 {
    DEFAULT_RECEIPT_TTL_MS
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
    /// Per-group idempotency receipt TTL in milliseconds (`0` = default 1 hour, minimum 60,000 ms).
    #[serde(default = "default_receipt_ttl_ms")]
    pub receipt_ttl_ms: u64,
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
    pub fn effective_receipt_ttl_ms(&self) -> Result<u64> {
        let ttl = if self.receipt_ttl_ms == 0 {
            DEFAULT_RECEIPT_TTL_MS
        } else {
            self.receipt_ttl_ms
        };
        if ttl < MIN_RECEIPT_TTL_MS {
            return Err(invalid("receipt_ttl_ms must be at least 60000 ms"));
        }
        Ok(ttl)
    }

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
        Ok(Self::load(config, cluster, client, false, None).await?.0)
    }

    /// Validate existing range binding and execute the durable SM compare-and-advance
    /// WAL fence BEFORE `Db::build`, returning typed proof for PM checkpointing.
    pub(crate) async fn fence_wal(
        config: &LocalConfig,
        cluster: &str,
        client: Arc<ClusterClient>,
        writer_token: u64,
        recovery_floor: u64,
    ) -> Result<WalFenceEvidence> {
        if writer_token == 0 {
            return Err(invalid("managed WAL fence requires writer_token >= 1"));
        }
        if config.storage_class == WalStorageClass::Memory {
            return Err(invalid(
                "managed failover prohibits Memory WAL storage class",
            ));
        }
        let _ = config.wal_config(cluster)?;
        let (store, prefix) = parse_and_resolve_store(config)?;
        let root = prefix.join("partition");
        let db_path = root.clone().join("db");
        let admin = AdminBuilder::new(db_path, store.clone()).build();
        if admin
            .read_manifest(None)
            .await
            .map_err(storage_error)?
            .is_none()
        {
            return CorruptSnafu {
                reason: "missing database manifest; never recreate on recovery",
            }
            .fail();
        }
        let binding = read_and_validate_binding(&store, &root, config, cluster).await?;
        let stream = StreamId(binding.stream_id);
        verify_stream(&client, config, stream).await?;
        let proof = client
            .fence_wal_writer(stream, writer_token, recovery_floor)
            .await
            .map_err(|e| match e {
                StorageError::WriterFenced { .. } => StaleRouteSnafu.build(),
                other => storage_error(other),
            })?;
        if proof.committed_end == 0 {
            return CorruptSnafu {
                reason: "empty recovery WAL",
            }
            .fail();
        }
        Ok(WalFenceEvidence {
            stream_id: stream.0,
            previous_epoch: proof.previous_epoch.0,
            sealed_epoch: proof.sealed_epoch.0,
            committed_end: proof.committed_end,
            writer_token: proof.writer_token,
        })
    }

    pub(crate) async fn load(
        config: &LocalConfig,
        cluster: &str,
        client: Arc<ClusterClient>,
        recover: bool,
        managed: Option<ManagedOpen>,
    ) -> Result<(Self, Option<Recovery>)> {
        let load_started = std::time::Instant::now();
        if recover && !matches!(config.mode, OpenMode::Open) {
            return Err(invalid("transfer requires an existing range"));
        }
        if let Some(m) = &managed {
            if m.writer_token == 0 {
                return Err(invalid("managed open requires writer_token >= 1"));
            }
            if config.storage_class == WalStorageClass::Memory {
                return Err(invalid(
                    "managed failover prohibits Memory WAL storage class",
                ));
            }
        }
        let mut boundary = None;
        let wal_config = config.wal_config(cluster)?;
        let (store, prefix) = parse_and_resolve_store(config)?;
        let root = prefix.clone().join("partition");
        let db_path = root.clone().join("db");
        let admin = AdminBuilder::new(db_path.clone(), store.clone()).build();
        let pre_manifest = admin.read_manifest(None).await.map_err(storage_error)?;

        let (gate_tx, gate_rx) = watch::channel(managed.is_none());
        let expected_compactor_epoch: Option<u64>;

        let wal = match config.mode {
            OpenMode::Create => {
                // A missing manifest is not proof of an unused generation. The
                // exclusive marker below arbitrates concurrent creators after this check.
                let contents = store
                    .list_with_delimiter(Some(&prefix))
                    .await
                    .map_err(storage_error)?;
                if pre_manifest.is_some()
                    || !contents.objects.is_empty()
                    || !contents.common_prefixes.is_empty()
                {
                    return CorruptSnafu {
                        reason: "generation prefix occupied; reconcile provisioning",
                    }
                    .fail();
                }
                put_new(
                    &store,
                    &root.clone().join("provisioning.json"),
                    &config.binding(cluster, 0),
                )
                .await?;
                let wal = if let Some(m) = &managed {
                    expected_compactor_epoch = Some(0);
                    LakeWal::create_managed(client, wal_config, m.writer_token)
                        .await
                        .map_err(storage_error)?
                        .with_write_gate(gate_rx)
                } else {
                    expected_compactor_epoch = None;
                    LakeWal::create(client, wal_config)
                        .await
                        .map_err(storage_error)?
                };
                put_new(
                    &store,
                    &root.join("binding.json"),
                    &config.binding(cluster, wal.stream_id().0),
                )
                .await?;
                wal
            }
            OpenMode::Open => {
                let Some(pre) = pre_manifest else {
                    return Err(invalid("missing database manifest; reconcile provisioning"));
                };
                let binding = read_and_validate_binding(&store, &root, config, cluster).await?;
                let stream = StreamId(binding.stream_id);
                if let Some(m) = &managed {
                    if pre.writer_epoch() >= m.writer_token {
                        return StaleRouteSnafu.fail();
                    }
                    expected_compactor_epoch = Some(pre.compactor_epoch());
                    verify_stream(&client, config, stream).await?;
                    let fence = if let Some(pf) = &m.pre_fenced {
                        if pf.stream_id != stream.0
                            || pf.writer_token != m.writer_token
                            || pf.committed_end == 0
                            || pf.committed_end < m.recovery_floor
                        {
                            return Err(invalid("mismatched pre-fenced WAL evidence"));
                        }
                        pf.clone()
                    } else {
                        let proof = client
                            .fence_wal_writer(stream, m.writer_token, m.recovery_floor)
                            .await
                            .map_err(|e| match e {
                                StorageError::WriterFenced { .. } => StaleRouteSnafu.build(),
                                other => storage_error(other),
                            })?;
                        if proof.committed_end == 0 {
                            return CorruptSnafu {
                                reason: "empty recovery WAL",
                            }
                            .fail();
                        }
                        WalFenceEvidence {
                            stream_id: stream.0,
                            previous_epoch: proof.previous_epoch.0,
                            sealed_epoch: proof.sealed_epoch.0,
                            committed_end: proof.committed_end,
                            writer_token: proof.writer_token,
                        }
                    };
                    if recover {
                        boundary = Some(Recovery {
                            stream_id: stream.0,
                            previous_epoch: fence.previous_epoch,
                            sealed_epoch: fence.sealed_epoch,
                            committed_end: fence.committed_end,
                            revision: 0,
                            writer_token: fence.writer_token,
                            manifest_writer_epoch: 0,
                            manifest_compactor_epoch: 0,
                        });
                    }
                    LakeWal::open_managed(
                        client,
                        wal_config,
                        stream,
                        m.writer_token,
                        Some(fence.committed_end),
                    )
                    .await
                    .map_err(storage_error)?
                    .with_recovery_floor(m.recovery_floor.max(fence.committed_end))
                    .with_write_gate(gate_rx)
                } else {
                    expected_compactor_epoch = None;
                    if recover {
                        verify_stream(&client, config, stream).await?;
                        let (previous, current, end) = client
                            .seal_for_recovery(stream)
                            .await
                            .map_err(storage_error)?;
                        if end.0 == 0 {
                            return CorruptSnafu {
                                reason: "empty recovery WAL",
                            }
                            .fail();
                        }
                        boundary = Some(Recovery {
                            stream_id: stream.0,
                            previous_epoch: previous.0,
                            sealed_epoch: current.0,
                            committed_end: end.0,
                            revision: 0,
                            writer_token: 0,
                            manifest_writer_epoch: 0,
                            manifest_compactor_epoch: 0,
                        });
                    }
                    LakeWal::open(client, wal_config, stream)
                        .await
                        .map_err(storage_error)?
                        .with_recovery_floor(boundary.as_ref().map_or(0, |b| b.committed_end))
                }
            }
        };

        let compactor_opts = CompactorOptions {
            poll_interval: Duration::from_secs(1),
            max_concurrent_compactions: 4,
            ..CompactorOptions::default()
        };
        let mut builder = if let Some(expected_compactor) = expected_compactor_epoch {
            let settings = Settings {
                garbage_collector_options: None,
                compactor_options: None,
                flush_interval: None,
                compression_codec: Some(CompressionCodec::Lz4),
                l0_max_ssts: 24,
                l0_max_ssts_per_key: 16,
                l0_flush_parallelism: 4,
                ..Settings::default()
            };
            let compactor = CompactorBuilder::new(db_path.clone(), store.clone())
                .with_options(compactor_opts)
                .with_expected_epoch(expected_compactor);
            Db::builder(db_path.clone(), store.clone())
                .with_settings(settings)
                .with_compactor_builder(compactor)
        } else {
            let settings = Settings {
                garbage_collector_options: None,
                flush_interval: None,
                compression_codec: Some(CompressionCodec::Lz4),
                l0_max_ssts: 24,
                l0_max_ssts_per_key: 16,
                l0_flush_parallelism: 4,
                compactor_options: Some(compactor_opts),
                ..Settings::default()
            };
            Db::builder(db_path.clone(), store.clone()).with_settings(settings)
        };
        if let Some(m) = &managed {
            builder = builder.with_epoch_claim(EpochClaim::AssignIfGreater(m.writer_token));
        }
        let db = builder
            .with_wal_writer(Box::new(wal))
            .build()
            .await
            .map_err(storage_error)?;

        // Post-open verification BEFORE unlocking new writes/keepalives or reporting Ready:
        // verify manifest writer_epoch, manifest compactor_epoch, and compactions file epoch.
        if let Some(m) = &managed {
            let expected_compactor = expected_compactor_epoch
                .and_then(|e| e.checked_add(1))
                .ok_or_else(|| invalid("compactor epoch overflow"))?;
            let verified = async {
                let post_manifest = admin
                    .read_manifest(None)
                    .await
                    .map_err(storage_error)?
                    .ok_or_else(|| invalid("post-open manifest missing"))?;
                let post_compactions =
                    admin
                        .read_compactions(None)
                        .await
                        .map_err(storage_error)?
                        .ok_or_else(|| invalid("post-open compactions state missing"))?;
                if post_manifest.writer_epoch() != m.writer_token
                    || post_manifest.compactor_epoch() != expected_compactor
                    || post_compactions.compactor_epoch() != expected_compactor
                {
                    return StaleRouteSnafu.fail();
                }
                Ok((
                    post_manifest.writer_epoch(),
                    post_manifest.compactor_epoch(),
                ))
            }
            .await;
            let (writer_ep, compactor_ep) = match verified {
                Ok(v) => v,
                Err(e) => {
                    let _ = db.close().await;
                    return Err(e);
                }
            };
            if let Some(report) = boundary.as_mut() {
                report.manifest_writer_epoch = writer_ep;
                report.manifest_compactor_epoch = compactor_ep;
            }
            let _ = gate_tx.send(true);
        }

        // The WAL initializer verifies the manifest and replays the committed
        // prefix through its own fence before Db::build returns.
        let receipt_ttl_ms = config.effective_receipt_ttl_ms()?;
        let store =
            Self::from_db_with_receipt_ttl(db, config.range.clone(), receipt_ttl_ms).await?;
        let recovery_ms = load_started.elapsed().as_millis() as u64;
        let wal_end = boundary.as_ref().map_or(0, |b| b.committed_end);
        store.record_recovery_stats(recovery_ms, wal_end);
        if let Some(report) = boundary.as_mut() {
            report.revision = store.revision().await;
        }
        Ok((store, boundary))
    }
}

fn parse_and_resolve_store(config: &LocalConfig) -> Result<(Arc<dyn ObjectStore>, Path)> {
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
    let env_opts: Vec<(String, String)> = match url.scheme() {
        "s3" => std::env::vars()
            .filter(|(k, _)| k.starts_with("AWS_"))
            .collect(),
        "gs" => std::env::vars()
            .filter(|(k, _)| k.starts_with("GOOGLE_") || k == "SERVICE_ACCOUNT")
            .collect(),
        "az" => std::env::vars()
            .filter(|(k, _)| k.starts_with("AZURE_") || k == "MSI_ENDPOINT")
            .collect(),
        _ => Vec::new(),
    };
    let (store, prefix) = object_store::parse_url_opts(&url, env_opts).map_err(storage_error)?;
    if prefix.as_ref().is_empty() {
        return Err(invalid("a dedicated object prefix is required"));
    }
    let store: Arc<dyn ObjectStore> = store.into();
    Ok((store, prefix))
}

async fn verify_stream(
    client: &ClusterClient,
    config: &LocalConfig,
    stream: StreamId,
) -> Result<()> {
    match client.describe_stream_by_name(&config.stream_name()).await {
        Ok(id) if id == stream => Ok(()),
        Ok(_) | Err(StorageError::UnknownStream { .. }) => CorruptSnafu {
            reason: "missing or mismatched recovery stream",
        }
        .fail(),
        Err(e) => Err(storage_error(e)),
    }
}

async fn read_and_validate_binding(
    store: &Arc<dyn ObjectStore>,
    root: &Path,
    config: &LocalConfig,
    cluster: &str,
) -> Result<Binding> {
    let marker = read_binding(store, &root.clone().join("provisioning.json")).await?;
    if marker != config.binding(cluster, 0) {
        return CorruptSnafu {
            reason: "partition provisioning marker mismatch",
        }
        .fail();
    }
    let binding = read_binding(store, &root.clone().join("binding.json")).await?;
    if binding != config.binding(cluster, binding.stream_id) {
        return CorruptSnafu {
            reason: "partition binding mismatch",
        }
        .fail();
    }
    Ok(binding)
}

async fn read_binding(store: &Arc<dyn ObjectStore>, binding_path: &Path) -> Result<Binding> {
    let raw = store
        .get(binding_path)
        .await
        .map_err(|error| match error {
            ObjectError::NotFound { .. } => CorruptSnafu {
                reason: "missing provisioning marker or partition binding",
            }
            .build(),
            other => storage_error(other),
        })?
        .bytes()
        .await
        .map_err(storage_error)?;
    serde_json::from_slice(&raw).map_err(|_| {
        CorruptSnafu {
            reason: "invalid partition binding",
        }
        .build()
    })
}

async fn put_new(store: &Arc<dyn ObjectStore>, key: &Path, binding: &Binding) -> Result<()> {
    let data = serde_json::to_vec(binding).map_err(storage_error)?;
    store
        .put_opts(key, data.into(), PutMode::Create.into())
        .await
        .map_err(storage_error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use partition_api::{Error, PartitionId, TableId};
    use url::Url;

    use super::*;

    #[tokio::test]
    async fn existing_manifest_cannot_bypass_missing_or_mismatched_marker() {
        let dir = tempfile::tempdir().unwrap();
        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(1),
            lower: None,
            upper: None,
        };
        let config = LocalConfig {
            mode: OpenMode::Open,
            object_store_url: Url::from_directory_path(dir.path()).unwrap().to_string(),
            generation: Uuid::new_v4().to_string(),
            range,
            replication_factor: 3,
            max_in_flight: 1,
            keepalive_ms: 500,
            storage_class: WalStorageClass::JournalS3,
            receipt_ttl_ms: 0,
        };
        let (store, prefix) = parse_and_resolve_store(&config).unwrap();
        let root = prefix.join("partition");
        let db = Db::builder(root.clone().join("db"), store.clone())
            .build()
            .await
            .unwrap();
        db.close().await.unwrap();
        let binding = config.binding("test", 42);
        put_new(&store, &root.clone().join("binding.json"), &binding)
            .await
            .unwrap();
        let client = Arc::new(ClusterClient::new(vec!["127.0.0.1:1".into()]));
        let fence = || PartitionStore::fence_wal(&config, "test", client.clone(), 2, 0);
        assert!(
            matches!(fence().await, Err(Error::Corrupt {reason, ..}) if reason.contains("missing provisioning marker"))
        );
        let marker = config.binding("another-cluster", 0);
        put_new(&store, &root.join("provisioning.json"), &marker)
            .await
            .unwrap();
        assert!(
            matches!(fence().await, Err(Error::Corrupt {reason, ..}) if reason.contains("marker mismatch"))
        );
    }
}
