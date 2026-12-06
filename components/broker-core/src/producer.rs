//! Globally monotonic 64-bit Kafka `producer_id` block allocator backed by MySQL.
//!
//! Each stateless `lake-broker` node reserves disjoint blocks of [`PRODUCER_ID_BLOCK_SIZE`]
//! IDs atomically from `broker_producer_id_block` and dispenses them in memory with zero
//! per-request MySQL contention.

use snafu::ResultExt;
use sqlx::Row;
use tokio::sync::Mutex;

use crate::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use crate::metadata::BrokerMetadataStore;

/// Number of `producer_id` values reserved per atomic MySQL block allocation.
pub const PRODUCER_ID_BLOCK_SIZE: i64 = 1_000;

/// Initial seed value matching `V1__broker_initial_schema.sql`.
const INITIAL_PRODUCER_ID_SEED: i64 = 1_000;

#[derive(Debug, Default)]
struct BlockState {
    next_id: i64,
    end_exclusive: i64,
}

/// Stateless-broker monotonic `producer_id` allocator.
pub struct ProducerIdAllocator {
    store: BrokerMetadataStore,
    block_size: i64,
    block: Mutex<BlockState>,
}

impl ProducerIdAllocator {
    pub fn new(store: BrokerMetadataStore) -> Self {
        Self::with_block_size(store, PRODUCER_ID_BLOCK_SIZE)
    }

    pub fn with_block_size(store: BrokerMetadataStore, block_size: i64) -> Self {
        Self {
            store,
            block_size: block_size.max(1),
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

    /// Atomically claim `[block_start, block_end)` from MySQL using a single connection's
    /// `LAST_INSERT_ID(expr)` session state.
    async fn reserve_next_block(&self) -> Result<(i64, i64), BrokerError> {
        let mut conn = self.store.pool().acquire().await.context(DatabaseSnafu {
            message: "acquire connection for producer_id block reservation",
        })?;

        for attempt in 0..2 {
            let res = sqlx::query(
                "UPDATE broker_producer_id_block \
                 SET next_producer_id = LAST_INSERT_ID(next_producer_id + ?) \
                 WHERE id = 1",
            )
            .bind(self.block_size)
            .execute(&mut *conn)
            .await
            .context(DatabaseSnafu {
                message: "reserve producer_id block in broker_producer_id_block",
            })?;

            if res.rows_affected() == 0 && attempt == 0 {
                sqlx::query(
                    "INSERT IGNORE INTO broker_producer_id_block (id, next_producer_id) VALUES (1, ?)",
                )
                .bind(INITIAL_PRODUCER_ID_SEED)
                .execute(&mut *conn)
                .await
                .context(DatabaseSnafu {
                    message: "seed broker_producer_id_block row",
                })?;
                continue;
            }

            if res.rows_affected() == 0 {
                return InternalSnafu {
                    message: "broker_producer_id_block row id=1 missing",
                }
                .fail();
            }

            let row = sqlx::query("SELECT LAST_INSERT_ID() AS block_end")
                .fetch_one(&mut *conn)
                .await
                .context(DatabaseSnafu {
                    message: "read LAST_INSERT_ID for producer_id block",
                })?;
            let block_end_u64: u64 = row.try_get("block_end").context(DatabaseSnafu {
                message: "decode producer_id block_end",
            })?;
            let block_end = i64::try_from(block_end_u64).map_err(|_| {
                InternalSnafu {
                    message: format!("producer_id overflow ({block_end_u64})"),
                }
                .build()
            })?;
            let block_start = block_end - self.block_size;
            if block_start < 0 {
                return InternalSnafu {
                    message: format!(
                        "invalid reserved producer_id block [{block_start}, {block_end})"
                    ),
                }
                .fail();
            }
            return Ok((block_start, block_end));
        }

        InternalSnafu {
            message: "failed to reserve producer_id block",
        }
        .fail()
    }
}
