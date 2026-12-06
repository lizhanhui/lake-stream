//! Integration tests for stream record timestamps (`LogAppendTime` / `CreateTime`),
//! `StreamRecord` reads, and timestamp-to-offset lookups across hot RAM, S3 cold
//! storage, retention trimming, and concurrent rollovers.

#[path = "timestamp_lookup_integration/create_time_and_snapshot.rs"]
mod create_time_and_snapshot;
#[path = "timestamp_lookup_integration/helpers.rs"]
mod helpers;
#[path = "timestamp_lookup_integration/hot_tail_and_read_bytes.rs"]
mod hot_tail_and_read_bytes;
#[path = "timestamp_lookup_integration/s3_cold_and_retention_trim.rs"]
mod s3_cold_and_retention_trim;
mod support;
