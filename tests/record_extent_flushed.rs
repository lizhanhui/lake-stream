//! Live MySQL integration tests for `MetadataStore::record_extent_sealed`,
//! `record_extent_flushed`, and `bump_epoch_and_seal_allocate` under Pillars 1–3:
//!
//! - `UpdateExtentSealed` carries explicit `start_offset` and is acknowledged
//!   before S3 flush begins (`Sealed -> UpdateExtentAck -> Flush -> Flushed`).
//! - `record_extent_flushed` enforces strict `Sealed -> Flushed` (plus
//!   idempotent `Flushed -> Flushed`) at exact `(epoch, start_offset, end_offset)`
//!   and rejects `Active`, missing-row, wrong-epoch, or range-mismatched flushes.
//! - `bump_epoch_and_seal_allocate` seals cleanly without unreplicated-rollover
//!   pruning or flushed-floor upward clamping.
//!
//! MySQL connection: inherited from `StreamManagerConfig::default().mysql_url()`.
//!
//! All scenarios run in a single `#[serial]` test to avoid races on shared tables.

#[path = "record_extent_flushed/ordering_and_guards.rs"]
mod ordering_and_guards;
#[path = "record_extent_flushed/progress_and_liveness.rs"]
mod progress_and_liveness;
#[path = "record_extent_flushed/seal_and_reconcile.rs"]
mod seal_and_reconcile;
mod support;

use common::config::StreamManagerConfig;
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentState, StorageClass, StreamId, TimestampType,
};
use serial_test::serial;
use stream_manager::metadata::{InitialActivation, MetadataStore, StreamSpec};

async fn fresh_store() -> MetadataStore {
    let url = StreamManagerConfig::default().mysql_url();
    support::clean_database(&url).await
}

/// Look up a single extent row so tests can assert on its state / offsets.
pub(crate) async fn get_extent(
    store: &MetadataStore,
    stream_id: StreamId,
    extent_id: ExtentId,
) -> ExtentRowSnapshot {
    let extents = store.get_extents(stream_id).await.expect("get_extents");
    let row = extents
        .into_iter()
        .find(|e| e.extent_id == extent_id)
        .unwrap_or_else(|| panic!("extent {extent_id} missing on stream {stream_id}"));
    ExtentRowSnapshot {
        state: row.state,
        start_offset: row.start_offset,
        end_offset: row.end_offset,
        epoch: row.epoch,
        s3_key: row.s3_key,
    }
}

#[derive(Debug)]
pub(crate) struct ExtentRowSnapshot {
    pub(crate) state: ExtentState,
    pub(crate) start_offset: u64,
    pub(crate) end_offset: u64,
    pub(crate) epoch: Epoch,
    pub(crate) s3_key: Option<String>,
}

/// Create a stream and allocate its first extent so Active-state tests have
/// something to transition. Returns `(stream_id, extent_id, epoch)`.
pub(crate) async fn setup_stream_with_active_extent(
    store: &MetadataStore,
    name: &str,
) -> (StreamId, ExtentId, Epoch) {
    let epoch = Epoch(0);
    let spec = StreamSpec {
        name,
        replication_factor: 1,
        storage_class: StorageClass::S3,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    };
    let (stream_id, extent_id, _) = store
        .create_stream_with_initial_extent(
            &spec,
            0,
            &[("127.0.0.1:1".to_string(), 0)],
            epoch,
            InitialActivation::Ready,
        )
        .await
        .expect("create_stream_with_initial_extent");
    (stream_id, extent_id, epoch)
}

#[tokio::test]
#[serial]
async fn record_extent_flushed_ordering_variants() {
    lake_stream::telemetry::init_logging("warn");

    let store = fresh_store().await;

    ordering_and_guards::run(&store).await;
    seal_and_reconcile::run(&store).await;
    progress_and_liveness::run(&store).await;
}
