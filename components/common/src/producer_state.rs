//! Per-stream idempotent producer sequence state table (`NUM_BATCHES_TO_RETAIN = 5`).
//!
//! Shared between `extent-node` (Primary validation, 5-batch deduplication, Secondary
//! replication, and Seal truncation) and `stream-manager` (failover snapshot truncation
//! and `RegisterExtent` handoff).

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use smallvec::SmallVec;

use crate::types::{EntrySequence, ErrorCode};

/// Maximum number of recent committed batches retained per `(stream, producer_id)`
/// for exact retry deduplication (matches Apache Kafka `ProducerStateEntry.NUM_BATCHES_TO_RETAIN`).
pub const NUM_BATCHES_TO_RETAIN: usize = 5;

/// Hard upper bound on distinct producer entries retained per stream to bound RAM.
pub const MAX_PRODUCERS_PER_STREAM: usize = 65_536;

/// Binary snapshot magic (`"LSPS"` = Lake Stream Producer State).
const SNAPSHOT_MAGIC: &[u8; 4] = b"LSPS";
const SNAPSHOT_VERSION: u8 = 1;

/// Advance a non-negative Kafka producer sequence number by `increment`, wrapping modulo
/// `2^31` (`i32::MAX -> 0`) identically to Apache Kafka's `DefaultRecordBatch.incrementSequence`.
#[inline]
pub const fn increment_sequence(sequence: i32, increment: i32) -> i32 {
    debug_assert!(sequence >= 0 && increment >= 0);
    (((sequence as u64) + (increment as u64)) & 0x7FFF_FFFF) as i32
}

/// Current wall-clock time in Unix epoch milliseconds.
#[inline]
pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Metadata retained for one committed batch in a producer's 5-batch deduplication window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerBatchMeta {
    pub producer_epoch: i16,
    pub first_seq: i32,
    pub last_seq: i32,
    pub base_offset: u64,
    pub offset_span: u32,
    pub timestamp_ms: u64,
}

impl ProducerBatchMeta {
    /// Inclusive highest logical offset covered by this batch (`base_offset + offset_span - 1`).
    #[inline]
    pub const fn last_offset(&self) -> u64 {
        self.base_offset
            .saturating_add(self.offset_span.saturating_sub(1) as u64)
    }

    /// Exclusive ending logical offset of this batch (`base_offset + offset_span`).
    #[inline]
    pub const fn end_offset(&self) -> u64 {
        self.base_offset.saturating_add(self.offset_span as u64)
    }
}

/// Per-producer state tracked inside a stream's [`ProducerStateTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerStateEntry {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub batches: SmallVec<[ProducerBatchMeta; NUM_BATCHES_TO_RETAIN]>,
    /// Previous epoch snapshot retained while a client-bumped epoch's first batch has not yet
    /// been sealed/truncated past, enabling exact rollback if a fallback seal discards it.
    pub prev_epoch_state: Option<Box<(i16, SmallVec<[ProducerBatchMeta; NUM_BATCHES_TO_RETAIN]>)>>,
    pub last_updated_ms: u64,
}

impl ProducerStateEntry {
    #[inline]
    fn find_duplicate(
        &self,
        producer_epoch: i16,
        first_seq: i32,
        last_seq: i32,
    ) -> Option<ProducerBatchMeta> {
        self.batches
            .iter()
            .rev()
            .find(|b| {
                b.producer_epoch == producer_epoch
                    && b.first_seq == first_seq
                    && b.last_seq == last_seq
            })
            .copied()
    }

    #[inline]
    fn push_batch(&mut self, meta: ProducerBatchMeta, now_ms: u64) {
        if self.batches.len() == NUM_BATCHES_TO_RETAIN {
            self.batches.remove(0);
        }
        self.batches.push(meta);
        self.last_updated_ms = now_ms;
    }
}

/// Outcome of validating a single entry against [`ProducerStateTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceCheck {
    /// Non-idempotent entry (`producer_id < 0`).
    NonIdempotent,
    /// First batch (`base_sequence == 0`) for a producer not currently tracked.
    AcceptNew,
    /// Next contiguous batch in the producer's current epoch.
    AcceptNext,
    /// Client-side epoch bump (`producer_epoch > current_epoch && base_sequence == 0`, KIP-360).
    AcceptEpochBump,
    /// Exact match against a batch inside the 5-batch deduplication window.
    Duplicate(ProducerBatchMeta),
    /// Protocol sequence/epoch violation.
    Reject { code: ErrorCode, message: String },
}

/// Atomic pre-validation plan for a multi-entry `AppendBatch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchSequencePlan {
    /// Every entry in the batch is new (or non-idempotent) and must be appended.
    AllNew,
    /// Every entry in the batch matched an already-committed batch in the 5-batch window.
    AllDuplicate {
        first_base_offset: u64,
        last_offset: u64,
        total_span: u32,
        max_timestamp_ms: u64,
    },
    /// First `skip_count` entries are already-committed duplicates; remaining entries are new.
    PrefixDuplicate {
        skip_count: usize,
        first_base_offset: u64,
        prefix_span: u32,
        prefix_max_ts: u64,
    },
}

/// Per-stream map of active idempotent producer states (`producer_id -> ProducerStateEntry`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProducerStateTable {
    entries: HashMap<i64, ProducerStateEntry>,
}

impl ProducerStateTable {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, producer_id: i64) -> Option<&ProducerStateEntry> {
        self.entries.get(&producer_id)
    }

    /// Validate a single entry against `self` without mutating state.
    pub fn check_entry(
        &self,
        seq: EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> SequenceCheck {
        Self::check_against_entry(
            self.entries.get(&seq.producer_id),
            seq,
            offset_span,
            now_ms,
            expiration_ms,
        )
    }

    fn check_against_entry(
        existing: Option<&ProducerStateEntry>,
        seq: EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> SequenceCheck {
        if !seq.is_enabled() {
            return SequenceCheck::NonIdempotent;
        }
        if seq.producer_epoch < 0 {
            return SequenceCheck::Reject {
                code: ErrorCode::InvalidProducerEpoch,
                message: format!(
                    "invalid negative producer_epoch {} for producer {}",
                    seq.producer_epoch, seq.producer_id
                ),
            };
        }
        if seq.base_sequence < 0 {
            return SequenceCheck::Reject {
                code: ErrorCode::OutOfOrderSequence,
                message: format!(
                    "invalid negative base_sequence {} for producer {}",
                    seq.base_sequence, seq.producer_id
                ),
            };
        }
        if offset_span == 0 || (offset_span - 1) > i32::MAX as u32 {
            return SequenceCheck::Reject {
                code: ErrorCode::OutOfOrderSequence,
                message: format!(
                    "invalid offset_span {offset_span} for producer {}",
                    seq.producer_id
                ),
            };
        }

        let last_seq = increment_sequence(seq.base_sequence, (offset_span - 1) as i32);

        let active_entry = existing.filter(|e| {
            expiration_ms == 0 || now_ms.saturating_sub(e.last_updated_ms) <= expiration_ms
        });

        let Some(entry) = active_entry else {
            return if seq.base_sequence == 0 {
                SequenceCheck::AcceptNew
            } else {
                SequenceCheck::Reject {
                    code: ErrorCode::UnknownProducerId,
                    message: format!(
                        "unknown producer_id {} with non-zero base_sequence {}",
                        seq.producer_id, seq.base_sequence
                    ),
                }
            };
        };

        if seq.producer_epoch < entry.producer_epoch {
            return SequenceCheck::Reject {
                code: ErrorCode::InvalidProducerEpoch,
                message: format!(
                    "stale producer_epoch {} < current {} for producer {}",
                    seq.producer_epoch, entry.producer_epoch, seq.producer_id
                ),
            };
        }

        if seq.producer_epoch > entry.producer_epoch {
            return if seq.base_sequence == 0 {
                SequenceCheck::AcceptEpochBump
            } else {
                SequenceCheck::Reject {
                    code: ErrorCode::OutOfOrderSequence,
                    message: format!(
                        "epoch bump {} -> {} requires base_sequence 0, got {} for producer {}",
                        entry.producer_epoch,
                        seq.producer_epoch,
                        seq.base_sequence,
                        seq.producer_id
                    ),
                }
            };
        }

        // Same epoch: first check 5-batch deduplication window.
        if let Some(dup) = entry.find_duplicate(seq.producer_epoch, seq.base_sequence, last_seq) {
            return SequenceCheck::Duplicate(dup);
        }

        let Some(latest) = entry.batches.last() else {
            return if seq.base_sequence == 0 {
                SequenceCheck::AcceptNew
            } else {
                SequenceCheck::Reject {
                    code: ErrorCode::OutOfOrderSequence,
                    message: format!(
                        "expected base_sequence 0 for empty producer {}, got {}",
                        seq.producer_id, seq.base_sequence
                    ),
                }
            };
        };

        let expected_next = increment_sequence(latest.last_seq, 1);
        if seq.base_sequence == expected_next {
            SequenceCheck::AcceptNext
        } else {
            SequenceCheck::Reject {
                code: ErrorCode::OutOfOrderSequence,
                message: format!(
                    "out of order sequence for producer {} epoch {}: expected {}, got {}",
                    seq.producer_id, seq.producer_epoch, expected_next, seq.base_sequence
                ),
            }
        }
    }

    /// Atomically pre-validate all entries in a multi-entry `AppendBatch` without mutating `self`.
    ///
    /// `items` contains `(offset_span, EntrySequence)` for every entry in order.
    pub fn plan_batch(
        &self,
        items: &[(u32, EntrySequence)],
        now_ms: u64,
        expiration_ms: u64,
    ) -> Result<BatchSequencePlan, (ErrorCode, String)> {
        if items.is_empty() || items.iter().all(|(_, s)| !s.is_enabled()) {
            return Ok(BatchSequencePlan::AllNew);
        }

        let mut overlay: HashMap<i64, ProducerStateEntry> = HashMap::new();
        let mut saw_new = false;
        let mut dup_count = 0usize;
        let mut first_dup_base_offset = 0u64;
        let mut last_dup_offset = 0u64;
        let mut dup_span = 0u32;
        let mut dup_max_ts = 0u64;

        for &(offset_span, seq) in items {
            if !seq.is_enabled() {
                saw_new = true;
                continue;
            }
            let current = overlay
                .get(&seq.producer_id)
                .or_else(|| self.entries.get(&seq.producer_id));
            match Self::check_against_entry(current, seq, offset_span, now_ms, expiration_ms) {
                SequenceCheck::NonIdempotent => {
                    saw_new = true;
                }
                SequenceCheck::Duplicate(meta) => {
                    if saw_new {
                        return Err((
                            ErrorCode::OutOfOrderSequence,
                            format!(
                                "duplicate entry (pid={}, epoch={}, seq={}) interleaved after new entry in batch",
                                seq.producer_id, seq.producer_epoch, seq.base_sequence
                            ),
                        ));
                    }
                    if dup_count == 0 {
                        first_dup_base_offset = meta.base_offset;
                    }
                    last_dup_offset = last_dup_offset.max(meta.last_offset());
                    dup_span = dup_span.saturating_add(meta.offset_span);
                    dup_max_ts = dup_max_ts.max(meta.timestamp_ms);
                    dup_count += 1;
                }
                SequenceCheck::AcceptNew
                | SequenceCheck::AcceptNext
                | SequenceCheck::AcceptEpochBump => {
                    saw_new = true;
                    let last_seq = increment_sequence(seq.base_sequence, (offset_span - 1) as i32);
                    let provisional = ProducerBatchMeta {
                        producer_epoch: seq.producer_epoch,
                        first_seq: seq.base_sequence,
                        last_seq,
                        base_offset: 0,
                        offset_span,
                        timestamp_ms: 0,
                    };
                    let entry = overlay.entry(seq.producer_id).or_insert_with(|| {
                        self.entries
                            .get(&seq.producer_id)
                            .filter(|e| {
                                expiration_ms == 0
                                    || now_ms.saturating_sub(e.last_updated_ms) <= expiration_ms
                            })
                            .cloned()
                            .unwrap_or_else(|| ProducerStateEntry {
                                producer_id: seq.producer_id,
                                producer_epoch: seq.producer_epoch,
                                batches: SmallVec::new(),
                                prev_epoch_state: None,
                                last_updated_ms: now_ms,
                            })
                    });
                    if seq.producer_epoch > entry.producer_epoch {
                        entry.producer_epoch = seq.producer_epoch;
                        entry.batches.clear();
                    }
                    entry.push_batch(provisional, now_ms);
                }
                SequenceCheck::Reject { code, message } => {
                    return Err((code, message));
                }
            }
        }

        if dup_count == 0 {
            Ok(BatchSequencePlan::AllNew)
        } else if dup_count == items.len() {
            Ok(BatchSequencePlan::AllDuplicate {
                first_base_offset: first_dup_base_offset,
                last_offset: last_dup_offset,
                total_span: dup_span,
                max_timestamp_ms: dup_max_ts,
            })
        } else {
            Ok(BatchSequencePlan::PrefixDuplicate {
                skip_count: dup_count,
                first_base_offset: first_dup_base_offset,
                prefix_span: dup_span,
                prefix_max_ts: dup_max_ts,
            })
        }
    }

    /// Record a committed (or replicated) entry into `self`.
    ///
    /// No-op when `!seq.is_enabled()`. Safe on both Primary (post-extent append) and
    /// Secondary (replicated forward) paths.
    pub fn record_committed(
        &mut self,
        seq: EntrySequence,
        base_offset: u64,
        offset_span: u32,
        timestamp_ms: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) {
        if !seq.is_enabled() || seq.producer_epoch < 0 || seq.base_sequence < 0 || offset_span == 0
        {
            return;
        }
        let last_seq = increment_sequence(seq.base_sequence, (offset_span - 1) as i32);
        let meta = ProducerBatchMeta {
            producer_epoch: seq.producer_epoch,
            first_seq: seq.base_sequence,
            last_seq,
            base_offset,
            offset_span,
            timestamp_ms,
        };

        if !self.entries.contains_key(&seq.producer_id)
            && self.entries.len() >= MAX_PRODUCERS_PER_STREAM
        {
            self.evict_expired_or_oldest(now_ms, expiration_ms);
        }

        match self.entries.get_mut(&seq.producer_id) {
            Some(entry) => {
                // Expired entry resets cleanly.
                if expiration_ms > 0 && now_ms.saturating_sub(entry.last_updated_ms) > expiration_ms
                {
                    entry.producer_epoch = seq.producer_epoch;
                    entry.batches.clear();
                    entry.prev_epoch_state = None;
                    entry.push_batch(meta, now_ms);
                    return;
                }
                if seq.producer_epoch > entry.producer_epoch {
                    let prev_epoch = entry.producer_epoch;
                    let prev_batches = std::mem::take(&mut entry.batches);
                    entry.prev_epoch_state = if prev_batches.is_empty() {
                        None
                    } else {
                        Some(Box::new((prev_epoch, prev_batches)))
                    };
                    entry.producer_epoch = seq.producer_epoch;
                    entry.push_batch(meta, now_ms);
                } else if seq.producer_epoch == entry.producer_epoch {
                    // Idempotent guard (e.g. duplicate Forward on Secondary).
                    if entry
                        .find_duplicate(seq.producer_epoch, seq.base_sequence, last_seq)
                        .is_some()
                    {
                        entry.last_updated_ms = now_ms;
                        return;
                    }
                    entry.push_batch(meta, now_ms);
                }
                // Stale epoch on replication is ignored.
            }
            None => {
                let mut batches = SmallVec::new();
                batches.push(meta);
                self.entries.insert(
                    seq.producer_id,
                    ProducerStateEntry {
                        producer_id: seq.producer_id,
                        producer_epoch: seq.producer_epoch,
                        batches,
                        prev_epoch_state: None,
                        last_updated_ms: now_ms,
                    },
                );
            }
        }
    }

    /// Strip all batch entries with `end_offset > committed_end_offset` (uncommitted suffix
    /// discarded by a fallback seal), rolling back uncommitted client epoch bumps via
    /// `prev_epoch_state` when needed.
    pub fn truncate_from_offset(&mut self, committed_end_offset: u64) {
        self.entries.retain(|_, entry| {
            entry
                .batches
                .retain(|b| b.end_offset() <= committed_end_offset);
            if entry.batches.is_empty() {
                if let Some(prev) = entry.prev_epoch_state.take() {
                    let (prev_epoch, mut prev_batches) = *prev;
                    prev_batches.retain(|b| b.end_offset() <= committed_end_offset);
                    if !prev_batches.is_empty() {
                        entry.producer_epoch = prev_epoch;
                        entry.batches = prev_batches;
                        return true;
                    }
                }
                false
            } else {
                // Once at least one batch of the current epoch is durably committed below
                // `committed_end_offset`, the prior-epoch rollback slot is no longer needed.
                if entry
                    .batches
                    .first()
                    .is_some_and(|b| b.end_offset() <= committed_end_offset)
                {
                    entry.prev_epoch_state = None;
                }
                true
            }
        });
    }

    /// Evict expired producer entries (or the single oldest entry if still at capacity).
    fn evict_expired_or_oldest(&mut self, now_ms: u64, expiration_ms: u64) {
        if expiration_ms > 0 {
            self.entries
                .retain(|_, e| now_ms.saturating_sub(e.last_updated_ms) <= expiration_ms);
        }
        if self.entries.len() >= MAX_PRODUCERS_PER_STREAM
            && let Some((&oldest_pid, _)) =
                self.entries.iter().min_by_key(|(_, e)| e.last_updated_ms)
        {
            self.entries.remove(&oldest_pid);
        }
    }

    /// Encode this table into a compact CRC32-protected binary snapshot.
    ///
    /// Returns `None` when empty (zero wire/storage overhead for non-idempotent streams).
    /// When `max_end_offset` is `Some(limit)`, encodes a truncated view at `limit` without
    /// mutating `self`.
    pub fn encode_snapshot(
        &self,
        max_end_offset: Option<u64>,
        now_ms: u64,
        expiration_ms: u64,
    ) -> Option<Bytes> {
        if self.entries.is_empty() {
            return None;
        }
        let mut filtered: Vec<ProducerStateEntry> = Vec::with_capacity(self.entries.len());
        for entry in self.entries.values() {
            if expiration_ms > 0 && now_ms.saturating_sub(entry.last_updated_ms) > expiration_ms {
                continue;
            }
            let mut copy = entry.clone();
            if let Some(limit) = max_end_offset {
                copy.batches.retain(|b| b.end_offset() <= limit);
                if copy.batches.is_empty() {
                    if let Some(prev) = copy.prev_epoch_state.take() {
                        let (prev_epoch, mut prev_batches) = *prev;
                        prev_batches.retain(|b| b.end_offset() <= limit);
                        if !prev_batches.is_empty() {
                            copy.producer_epoch = prev_epoch;
                            copy.batches = prev_batches;
                        } else {
                            continue;
                        }
                    } else {
                        continue;
                    }
                } else {
                    copy.prev_epoch_state = None;
                }
            }
            if !copy.batches.is_empty() {
                filtered.push(copy);
            }
        }
        if filtered.is_empty() {
            return None;
        }

        // Deterministic order by producer_id for clean diffs and tests.
        filtered.sort_unstable_by_key(|e| e.producer_id);

        let mut buf = BytesMut::with_capacity(13 + filtered.len() * 64);
        buf.put_slice(SNAPSHOT_MAGIC);
        buf.put_u8(SNAPSHOT_VERSION);
        buf.put_u32(filtered.len() as u32);

        for e in &filtered {
            buf.put_i64(e.producer_id);
            buf.put_i16(e.producer_epoch);
            buf.put_u64(e.last_updated_ms);
            buf.put_u8(e.batches.len() as u8);
            for b in &e.batches {
                encode_batch_meta(&mut buf, b);
            }
            match &e.prev_epoch_state {
                Some(prev) if !prev.1.is_empty() => {
                    buf.put_u8(1);
                    buf.put_i16(prev.0);
                    buf.put_u8(prev.1.len() as u8);
                    for b in &prev.1 {
                        encode_batch_meta(&mut buf, b);
                    }
                }
                _ => {
                    buf.put_u8(0);
                }
            }
        }

        let crc = crc32fast::hash(&buf);
        buf.put_u32(crc);
        Some(buf.freeze())
    }

    /// Decode a binary snapshot produced by [`Self::encode_snapshot`].
    pub fn decode_snapshot(data: &[u8]) -> Result<Self, String> {
        if data.is_empty() {
            return Ok(Self::new());
        }
        if data.len() < 13 {
            return Err(format!(
                "producer_state snapshot too short ({} bytes)",
                data.len()
            ));
        }
        if &data[0..4] != SNAPSHOT_MAGIC {
            return Err("invalid producer_state snapshot magic".to_string());
        }
        let version = data[4];
        if version != SNAPSHOT_VERSION {
            return Err(format!(
                "unsupported producer_state snapshot version {version}"
            ));
        }
        let payload_end = data.len() - 4;
        let expected_crc = u32::from_be_bytes(data[payload_end..].try_into().unwrap());
        let actual_crc = crc32fast::hash(&data[..payload_end]);
        if actual_crc != expected_crc {
            return Err(format!(
                "producer_state snapshot CRC32 mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            ));
        }

        let mut pos = 5usize;
        let count = read_u32(data, &mut pos, payload_end)? as usize;
        let mut entries = HashMap::with_capacity(count.min(MAX_PRODUCERS_PER_STREAM));

        for _ in 0..count {
            let producer_id = read_i64(data, &mut pos, payload_end)?;
            let producer_epoch = read_i16(data, &mut pos, payload_end)?;
            let last_updated_ms = read_u64(data, &mut pos, payload_end)?;
            let batch_count = read_u8(data, &mut pos, payload_end)? as usize;
            if batch_count > NUM_BATCHES_TO_RETAIN {
                return Err(format!(
                    "producer_state snapshot batch_count {batch_count} > {NUM_BATCHES_TO_RETAIN}"
                ));
            }
            let mut batches = SmallVec::with_capacity(batch_count);
            for _ in 0..batch_count {
                batches.push(decode_batch_meta(data, &mut pos, payload_end)?);
            }
            let has_prev = read_u8(data, &mut pos, payload_end)?;
            let prev_epoch_state = if has_prev == 1 {
                let prev_epoch = read_i16(data, &mut pos, payload_end)?;
                let prev_count = read_u8(data, &mut pos, payload_end)? as usize;
                if prev_count > NUM_BATCHES_TO_RETAIN {
                    return Err(format!(
                        "producer_state snapshot prev_count {prev_count} > {NUM_BATCHES_TO_RETAIN}"
                    ));
                }
                let mut prev_batches = SmallVec::with_capacity(prev_count);
                for _ in 0..prev_count {
                    prev_batches.push(decode_batch_meta(data, &mut pos, payload_end)?);
                }
                Some(Box::new((prev_epoch, prev_batches)))
            } else if has_prev == 0 {
                None
            } else {
                return Err(format!("invalid has_prev flag {has_prev}"));
            };

            entries.insert(
                producer_id,
                ProducerStateEntry {
                    producer_id,
                    producer_epoch,
                    batches,
                    prev_epoch_state,
                    last_updated_ms,
                },
            );
        }

        if pos != payload_end {
            return Err(format!(
                "trailing bytes in producer_state snapshot: pos={pos}, expected={payload_end}"
            ));
        }

        Ok(Self { entries })
    }
}

/// Decode a `producer_state` snapshot blob, truncate all uncommitted entries above
/// `committed_end_offset`, and re-encode (returning `None` if empty or corrupt).
pub fn truncate_producer_state_blob(blob: &[u8], committed_end_offset: u64) -> Option<Bytes> {
    if blob.is_empty() {
        return None;
    }
    let mut table = ProducerStateTable::decode_snapshot(blob).ok()?;
    table.truncate_from_offset(committed_end_offset);
    table.encode_snapshot(None, 0, 0)
}

#[inline]
fn encode_batch_meta(buf: &mut BytesMut, b: &ProducerBatchMeta) {
    buf.put_i16(b.producer_epoch);
    buf.put_i32(b.first_seq);
    buf.put_i32(b.last_seq);
    buf.put_u64(b.base_offset);
    buf.put_u32(b.offset_span);
    buf.put_u64(b.timestamp_ms);
}

#[inline]
fn decode_batch_meta(
    data: &[u8],
    pos: &mut usize,
    end: usize,
) -> Result<ProducerBatchMeta, String> {
    Ok(ProducerBatchMeta {
        producer_epoch: read_i16(data, pos, end)?,
        first_seq: read_i32(data, pos, end)?,
        last_seq: read_i32(data, pos, end)?,
        base_offset: read_u64(data, pos, end)?,
        offset_span: read_u32(data, pos, end)?,
        timestamp_ms: read_u64(data, pos, end)?,
    })
}

#[inline]
fn read_u8(data: &[u8], pos: &mut usize, end: usize) -> Result<u8, String> {
    if *pos + 1 > end {
        return Err("truncated producer_state snapshot".to_string());
    }
    let v = data[*pos];
    *pos += 1;
    Ok(v)
}

#[inline]
fn read_i16(data: &[u8], pos: &mut usize, end: usize) -> Result<i16, String> {
    if *pos + 2 > end {
        return Err("truncated producer_state snapshot".to_string());
    }
    let v = i16::from_be_bytes(data[*pos..*pos + 2].try_into().unwrap());
    *pos += 2;
    Ok(v)
}

#[inline]
fn read_i32(data: &[u8], pos: &mut usize, end: usize) -> Result<i32, String> {
    if *pos + 4 > end {
        return Err("truncated producer_state snapshot".to_string());
    }
    let v = i32::from_be_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

#[inline]
fn read_u32(data: &[u8], pos: &mut usize, end: usize) -> Result<u32, String> {
    if *pos + 4 > end {
        return Err("truncated producer_state snapshot".to_string());
    }
    let v = u32::from_be_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

#[inline]
fn read_i64(data: &[u8], pos: &mut usize, end: usize) -> Result<i64, String> {
    if *pos + 8 > end {
        return Err("truncated producer_state snapshot".to_string());
    }
    let v = i64::from_be_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

#[inline]
fn read_u64(data: &[u8], pos: &mut usize, end: usize) -> Result<u64, String> {
    if *pos + 8 > end {
        return Err("truncated producer_state snapshot".to_string());
    }
    let v = u64::from_be_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seq(pid: i64, epoch: i16, base: i32) -> EntrySequence {
        EntrySequence {
            producer_id: pid,
            producer_epoch: epoch,
            base_sequence: base,
        }
    }

    #[test]
    fn sequence_wraparound_at_i32_max() {
        assert_eq!(increment_sequence(0, 1), 1);
        assert_eq!(increment_sequence(i32::MAX, 0), i32::MAX);
        assert_eq!(increment_sequence(i32::MAX, 1), 0);
        assert_eq!(increment_sequence(i32::MAX - 2, 5), 2);

        let mut tbl = ProducerStateTable::new();
        let exp = 60_000;
        // Bootstrap at 0, then simulate advancing near i32::MAX.
        tbl.record_committed(seq(1000, 0, i32::MAX - 2), 100, 3, 500, 1_000, exp);
        // Last seq was i32::MAX; next expected must wrap to 0!
        assert_eq!(
            tbl.check_entry(seq(1000, 0, 0), 2, 1_001, exp),
            SequenceCheck::AcceptNext
        );
        tbl.record_committed(seq(1000, 0, 0), 103, 2, 501, 1_001, exp);
        // Retry across the wraparound boundary deduplicates cleanly.
        assert_eq!(
            tbl.check_entry(seq(1000, 0, i32::MAX - 2), 3, 1_002, exp),
            SequenceCheck::Duplicate(ProducerBatchMeta {
                producer_epoch: 0,
                first_seq: i32::MAX - 2,
                last_seq: i32::MAX,
                base_offset: 100,
                offset_span: 3,
                timestamp_ms: 500,
            })
        );
        assert_eq!(
            tbl.check_entry(seq(1000, 0, 2), 1, 1_002, exp),
            SequenceCheck::AcceptNext
        );
    }

    #[test]
    fn five_batch_window_dedup_and_eviction() {
        let mut tbl = ProducerStateTable::new();
        let exp = 60_000;

        // Unknown producer with non-zero sequence -> UnknownProducerId.
        assert!(matches!(
            tbl.check_entry(seq(1000, 0, 1), 1, 100, exp),
            SequenceCheck::Reject {
                code: ErrorCode::UnknownProducerId,
                ..
            }
        ));

        // Append 6 batches (span = 2 each: seqs 0..2, 2..4, 4..6, 6..8, 8..10, 10..12).
        for i in 0..6u32 {
            let s = (i * 2) as i32;
            let expected_check = if i == 0 {
                SequenceCheck::AcceptNew
            } else {
                SequenceCheck::AcceptNext
            };
            assert_eq!(
                tbl.check_entry(seq(1000, 0, s), 2, 100 + i as u64, exp),
                expected_check
            );
            tbl.record_committed(
                seq(1000, 0, s),
                (i * 2) as u64,
                2,
                1_000 + i as u64,
                100 + i as u64,
                exp,
            );
        }

        // Batches 1..=5 are in the 5-batch dedup window.
        for i in 1..6u32 {
            let s = (i * 2) as i32;
            assert_eq!(
                tbl.check_entry(seq(1000, 0, s), 2, 200, exp),
                SequenceCheck::Duplicate(ProducerBatchMeta {
                    producer_epoch: 0,
                    first_seq: s,
                    last_seq: s + 1,
                    base_offset: (i * 2) as u64,
                    offset_span: 2,
                    timestamp_ms: 1_000 + i as u64,
                })
            );
        }

        // Batch 0 was evicted from the 5-batch window -> OutOfOrderSequence.
        assert!(matches!(
            tbl.check_entry(seq(1000, 0, 0), 2, 200, exp),
            SequenceCheck::Reject {
                code: ErrorCode::OutOfOrderSequence,
                ..
            }
        ));
    }

    #[test]
    fn epoch_bump_and_truncation_rollback() {
        let mut tbl = ProducerStateTable::new();
        let exp = 60_000;

        tbl.record_committed(seq(1000, 0, 0), 0, 3, 100, 10, exp);
        tbl.record_committed(seq(1000, 0, 3), 3, 2, 101, 11, exp);

        // Stale epoch rejected.
        assert!(matches!(
            tbl.check_entry(seq(1000, 0, 0), 1, 12, exp),
            SequenceCheck::Reject {
                code: ErrorCode::OutOfOrderSequence,
                ..
            }
        ));

        // Epoch bump with non-zero base_seq rejected.
        assert!(matches!(
            tbl.check_entry(seq(1000, 1, 1), 1, 12, exp),
            SequenceCheck::Reject {
                code: ErrorCode::OutOfOrderSequence,
                ..
            }
        ));

        // Epoch bump with base_seq == 0 accepted.
        assert_eq!(
            tbl.check_entry(seq(1000, 1, 0), 2, 12, exp),
            SequenceCheck::AcceptEpochBump
        );
        tbl.record_committed(seq(1000, 1, 0), 5, 2, 102, 12, exp);

        // Old epoch 0 is now InvalidProducerEpoch.
        assert!(matches!(
            tbl.check_entry(seq(1000, 0, 5), 1, 13, exp),
            SequenceCheck::Reject {
                code: ErrorCode::InvalidProducerEpoch,
                ..
            }
        ));

        // Simulate fallback seal truncating uncommitted offset >= 5: must roll back to epoch 0!
        tbl.truncate_from_offset(5);
        assert_eq!(tbl.get(1000).unwrap().producer_epoch, 0);
        assert_eq!(tbl.get(1000).unwrap().batches.len(), 2);
        assert_eq!(
            tbl.check_entry(seq(1000, 0, 5), 1, 14, exp),
            SequenceCheck::AcceptNext
        );
        assert_eq!(
            tbl.check_entry(seq(1000, 1, 0), 2, 14, exp),
            SequenceCheck::AcceptEpochBump
        );
    }

    #[test]
    fn batch_plan_handles_all_new_all_dup_prefix_dup_and_atomic_reject() {
        let mut tbl = ProducerStateTable::new();
        let exp = 60_000;
        tbl.record_committed(seq(1000, 0, 0), 10, 2, 500, 1, exp);
        tbl.record_committed(seq(1000, 0, 2), 12, 3, 505, 2, exp);

        // All duplicate
        let p = tbl
            .plan_batch(&[(2, seq(1000, 0, 0)), (3, seq(1000, 0, 2))], 3, exp)
            .unwrap();
        assert_eq!(
            p,
            BatchSequencePlan::AllDuplicate {
                first_base_offset: 10,
                last_offset: 14,
                total_span: 5,
                max_timestamp_ms: 505,
            }
        );

        // Prefix duplicate + new suffix
        let p = tbl
            .plan_batch(
                &[
                    (2, seq(1000, 0, 0)),
                    (3, seq(1000, 0, 2)),
                    (4, seq(1000, 0, 5)),
                    (1, seq(1000, 0, 9)),
                ],
                3,
                exp,
            )
            .unwrap();
        assert_eq!(
            p,
            BatchSequencePlan::PrefixDuplicate {
                skip_count: 2,
                first_base_offset: 10,
                prefix_span: 5,
                prefix_max_ts: 505,
            }
        );

        // Atomic reject when second entry is out of order (gap: 5..7 then 8)
        let err = tbl
            .plan_batch(&[(2, seq(1000, 0, 5)), (1, seq(1000, 0, 8))], 3, exp)
            .unwrap_err();
        assert_eq!(err.0, ErrorCode::OutOfOrderSequence);
    }

    #[test]
    fn snapshot_encode_decode_and_truncate_round_trip() {
        let mut tbl = ProducerStateTable::new();
        tbl.record_committed(seq(1000, 0, 0), 0, 3, 1_000, 500, 0);
        tbl.record_committed(seq(1000, 0, 3), 3, 2, 1_010, 501, 0);
        tbl.record_committed(seq(2000, 2, 0), 5, 4, 1_020, 502, 0);

        let snap = tbl.encode_snapshot(None, 505, 0).expect("non-empty snap");
        let decoded = ProducerStateTable::decode_snapshot(&snap).unwrap();
        assert_eq!(decoded, tbl);

        // Truncate blob at offset 5 drops producer 2000 cleanly.
        let truncated_blob = truncate_producer_state_blob(&snap, 5).expect("still has pid 1000");
        let truncated = ProducerStateTable::decode_snapshot(&truncated_blob).unwrap();
        assert_eq!(truncated.len(), 1);
        assert!(truncated.get(1000).is_some());
        assert!(truncated.get(2000).is_none());

        // Corrupt CRC fails decode.
        let mut bad = snap.to_vec();
        *bad.last_mut().unwrap() ^= 0xFF;
        assert!(ProducerStateTable::decode_snapshot(&bad).is_err());
    }
}
