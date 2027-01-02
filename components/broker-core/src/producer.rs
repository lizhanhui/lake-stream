//! Globally monotonic 64-bit Kafka `producer_id` block allocator backed by Partition Manager.
//!
//! Each stateless `broker` node reserves disjoint blocks of [`PRODUCER_ID_BLOCK_SIZE`]
//! IDs atomically from PM (`ReserveProducerBlock`) and dispenses them in memory with zero
//! per-request RPC contention.

use partition_client::broker::{BrokerMutation, BrokerResult};
use tokio::sync::Mutex;

use crate::errors::{BrokerError, MetadataSnafu};
use crate::metadata::BrokerMetadataStore;

/// Number of `producer_id` values reserved per atomic PM block allocation.
pub const PRODUCER_ID_BLOCK_SIZE: i64 = partition_client::broker::PRODUCER_ID_BLOCK_SIZE;

#[derive(Debug, Default)]
struct BlockState {
    next_id: i64,
    end_exclusive: i64,
}

/// Stateless-broker monotonic `producer_id` allocator.
pub struct ProducerIdAllocator {
    store: BrokerMetadataStore,
    block: Mutex<BlockState>,
}

impl ProducerIdAllocator {
    pub fn new(store: BrokerMetadataStore) -> Self {
        Self {
            store,
            block: Mutex::new(BlockState::default()),
        }
    }

    /// Allocate the next globally unique, monotonically increasing positive `producer_id`.
    pub async fn allocate_producer_id(&self) -> Result<i64, BrokerError> {
        let mut guard = self.block.lock().await;
        if guard.next_id < guard.end_exclusive {
            let id = guard.next_id;
            guard.next_id += 1;
            return Ok(id);
        }

        let (block_start, block_end) = self.reserve_next_block().await?;
        guard.next_id = block_start + 1;
        guard.end_exclusive = block_end;
        Ok(block_start)
    }

    /// Atomically claim `[block_start, block_end)` from PM with stable `request_id` idempotency.
    async fn reserve_next_block(&self) -> Result<(i64, i64), BrokerError> {
        let (res, _) = self
            .store
            .mutate_registered(BrokerMutation::ReserveProducerBlock)
            .await?;
        match res {
            BrokerResult::ProducerBlock(b) => Ok((b.start_inclusive, b.end_exclusive)),
            other => MetadataSnafu {
                message: format!("unexpected ReserveProducerBlock reply: {other:?}"),
            }
            .fail(),
        }
    }
}
