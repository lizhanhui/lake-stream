use std::time::Duration;

use common::errors::{ExtentImmutableSnafu, InternalSnafu, StorageError};
use common::types::{
    ENTRY_HEADER_SIZE, ExtentId, ExtentInfo, ExtentState, Offset, StreamId, StreamRecord,
};

use super::ClusterClient;

impl ClusterClient {
    /// Read up to `max_entries` entries starting at logical `offset` (floor-aligned),
    /// seamlessly spanning across extent boundaries until `max_entries` entries have
    /// been collected or the active tail is reached.
    ///
    /// **Consistency note:** For active (`ExtentState::Mutable`) extents, `read` /
    /// `read_bytes` hedges across live replicas to minimize tail latency, and an
    /// active Secondary serves up to its local replicated frontier rather than the
    /// Primary's quorum or `JournalS3` disk watermark. Callers that require strict
    /// quorum- and journal-bounded reads on active extents (such as Kafka `Fetch`)
    /// must use [`Self::read_extent_bounded`].
    pub async fn read(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u16,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_bytes(stream_id, offset, max_entries as u32, 0)
            .await
    }

    /// Byte-bounded variant of [`Self::read`] (ideal for Kafka `Fetch`), returning up
    /// to `max_entries` entries and at most `max_bytes` payload+header bytes (`0` = server default,
    /// always returning at least 1 entry if available).
    pub async fn read_bytes(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }

        let target = max_entries as usize;
        let mut results = Vec::with_capacity(target.min(1024));
        let mut collected_wire_bytes = 0usize;
        let mut next_offset = offset;

        while results.len() < target {
            let remaining_entries = (target - results.len()) as u32;
            let remaining_bytes = if max_bytes > 0 {
                let cap = max_bytes as usize;
                if !results.is_empty() && collected_wire_bytes >= cap {
                    break;
                }
                cap.saturating_sub(collected_wire_bytes).max(1) as u32
            } else {
                0
            };

            let (msgs, stop_after_batch) = match self
                .read_single_extent(stream_id, next_offset, remaining_entries, remaining_bytes)
                .await
            {
                Ok(res) => res,
                Err(StorageError::InvalidOffset { .. }) if !results.is_empty() => break,
                Err(e) => return Err(e),
            };
            if msgs.is_empty() {
                break;
            }
            for m in msgs {
                let entry_wire = ENTRY_HEADER_SIZE + m.payload.len();
                if max_bytes > 0
                    && !results.is_empty()
                    && collected_wire_bytes + entry_wire > max_bytes as usize
                {
                    return Ok(results);
                }
                next_offset = m.next_offset();
                collected_wire_bytes += entry_wire;
                results.push(m);
            }
            if stop_after_batch {
                break;
            }
        }

        Ok(results)
    }

    async fn read_single_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<(Vec<StreamRecord>, bool), StorageError> {
        let sm_deadline = std::time::Instant::now() + self.request_timeout;
        let mut waited_for_ready = false;
        let mut retried_en_io = false;
        let mut rollover_delays = [1, 2, 4, 8, 16, 32, 64].into_iter();
        loop {
            if std::time::Instant::now() >= sm_deadline {
                return Err(common::errors::NetworkSnafu {
                    message: "RPC request timeout",
                }
                .build());
            }
            let extent_info = match self
                .seek_extent_by_deadline(stream_id, offset, sm_deadline)
                .await
            {
                Ok(info) => info,
                Err(e @ StorageError::InvalidOffset { .. })
                    if !waited_for_ready && self.routes.lock().await.get(&stream_id).is_none() =>
                {
                    match self
                        .try_refresh_route_by_deadline(stream_id, sm_deadline)
                        .await
                    {
                        Ok(None) => {
                            waited_for_ready = true;
                            let _ = self
                                .wait_stream_ready_by_deadline(
                                    stream_id,
                                    sm_deadline,
                                    self.request_timeout,
                                )
                                .await?;
                            self.seek_extent_by_deadline(stream_id, offset, sm_deadline)
                                .await?
                        }
                        Ok(Some(_)) => {
                            // Stream finished initial placement while `sm.seek` was in flight:
                            // retry `seek` once against the newly ready extent within the same deadline.
                            waited_for_ready = true;
                            self.seek_extent_by_deadline(stream_id, offset, sm_deadline)
                                .await?
                        }
                        Err(unknown @ StorageError::UnknownStream { .. }) => return Err(unknown),
                        Err(
                            transport @ (StorageError::Network { .. } | StorageError::Io { .. }),
                        ) => {
                            return Err(transport);
                        }
                        Err(_) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            };
            match self
                .read_single_extent_from_info(
                    stream_id,
                    offset,
                    max_entries,
                    max_bytes,
                    &extent_info,
                    false,
                )
                .await
            {
                // Autonomous rollover can commit a successor before SM applies the seal.
                // An empty predecessor below the stream HWM is not EOF. Re-seek through
                // SM within the same cumulative deadline rather than resetting the clock.
                Ok((msgs, hwm, _, _))
                    if msgs.is_empty()
                        && offset.0 < hwm.0
                        && extent_info.state == ExtentState::Mutable =>
                {
                    let Some(delay_ms) = rollover_delays.next() else {
                        return Err(ExtentImmutableSnafu {
                            extent_id: ExtentId(extent_info.extent_id),
                        }
                        .build());
                    };
                    let Some(rem) = sm_deadline.checked_duration_since(std::time::Instant::now())
                    else {
                        return Err(ExtentImmutableSnafu {
                            extent_id: ExtentId(extent_info.extent_id),
                        }
                        .build());
                    };
                    if rem.is_zero() {
                        return Err(ExtentImmutableSnafu {
                            extent_id: ExtentId(extent_info.extent_id),
                        }
                        .build());
                    }
                    tokio::time::sleep(Duration::from_millis(delay_ms).min(rem)).await;
                }
                Ok((msgs, _, stop, _)) => return Ok((msgs, stop)),
                Err(e @ (StorageError::Network { .. } | StorageError::Internal { .. }))
                    if !retried_en_io =>
                {
                    retried_en_io = true;
                    let Some(rem) = sm_deadline.checked_duration_since(std::time::Instant::now())
                    else {
                        return Err(e);
                    };
                    if rem.is_zero() {
                        return Err(e);
                    }
                    tokio::time::sleep(Duration::from_millis(10).min(rem)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Read directly from a cached `ExtentInfo` without contacting StreamManager/MySQL.
    ///
    /// For `ExtentState::Mutable` extents, reads strictly from the Primary replica
    /// (zero Secondary hedging) so `ReadResp` and `high_watermark` are strictly
    /// bounded by the Primary's quorum-committed offset (`KB-001`).
    ///
    /// Returns `(records, high_watermark, reached_active_tail, is_active_primary)`.
    pub async fn read_extent_bounded(
        &self,
        stream_id: StreamId,
        extent_info: &ExtentInfo,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<(Vec<StreamRecord>, Offset, bool, bool), StorageError> {
        self.read_single_extent_from_info(
            stream_id,
            offset,
            max_entries,
            max_bytes,
            extent_info,
            true,
        )
        .await
    }

    async fn read_single_extent_from_info(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
        extent_info: &ExtentInfo,
        primary_only_active: bool,
    ) -> Result<(Vec<StreamRecord>, Offset, bool, bool), StorageError> {
        let extent_id = ExtentId(extent_info.extent_id);
        let state = extent_info.state;
        // ISSUE5-001: Clamp per-extent reads for non-Active extents by authoritative
        // logical `max_offset = extent_info.end_offset` (not entry count) so variable-stride
        // entries can never spill into discarded unacknowledged suffixes on an old Primary
        // or a wider S3 object.
        let max_offset = if state != ExtentState::Mutable {
            if offset.0 >= extent_info.end_offset {
                return Ok((Vec::new(), Offset(extent_info.end_offset), true, false));
            }
            extent_info.end_offset
        } else {
            0
        };
        if max_entries == 0 {
            return Ok((
                Vec::new(),
                Offset(extent_info.end_offset),
                state == ExtentState::Mutable,
                false,
            ));
        }
        let cold_s3_key = if state == ExtentState::Flushed {
            extent_info.s3_key.as_deref()
        } else {
            None
        };
        let live_replicas: Vec<(String, u8)> = extent_info
            .replicas
            .iter()
            .filter(|r| {
                r.is_alive
                    && (!primary_only_active
                        || state != ExtentState::Mutable
                        || r.role == common::types::ROLE_PRIMARY)
            })
            .map(|r| (r.node_addr.clone(), r.role))
            .collect();

        if live_replicas.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no live replica available to read stream {stream_id} extent {}",
                    extent_info.extent_id
                ),
            }
            .build());
        }

        let limit = max_entries as usize;
        let effective_byte_cap = if max_bytes > 0 {
            (max_bytes as usize).min(16 * 1024 * 1024)
        } else {
            16 * 1024 * 1024
        };
        let mut saw_empty_active_secondary: Option<Offset> = None;
        let mut last_err: Option<StorageError> = None;

        type ClassifiedExtentRead = (Vec<StreamRecord>, Offset, bool, bool);
        let classify = |addr: &str,
                        role: u8,
                        res: Result<(Vec<StreamRecord>, Offset, bool), StorageError>|
         -> Result<Option<ClassifiedExtentRead>, StorageError> {
            match res {
                Ok((mut msgs, hwm, is_active_primary)) => {
                    msgs.truncate(limit);
                    let live_primary = state == ExtentState::Mutable
                        && role == common::types::ROLE_PRIMARY
                        && is_active_primary;
                    if !msgs.is_empty() {
                        let wire_bytes: usize = msgs
                            .iter()
                            .map(|m| ENTRY_HEADER_SIZE + m.payload.len())
                            .sum();
                        let reached_active_tail =
                            live_primary && msgs.len() < limit && wire_bytes < effective_byte_cap;
                        Ok(Some((msgs, hwm, reached_active_tail, live_primary)))
                    } else if state != ExtentState::Mutable {
                        Err(InternalSnafu {
                            message: format!(
                                "replica {addr} returned empty read for {state:?} extent {} of stream {stream_id} at offset {} (< end_offset {})",
                                extent_info.extent_id, offset.0, extent_info.end_offset
                            ),
                        }
                        .build())
                    } else if role == common::types::ROLE_PRIMARY {
                        // KBC-002: If the cached Active extent has since been sealed or this node
                        // is no longer the unsealed Primary, error so callers invalidate their
                        // extent cache and re-seek via StreamManager instead of stalling forever.
                        if primary_only_active && !is_active_primary {
                            Err(ExtentImmutableSnafu { extent_id }.build())
                        } else {
                            Ok(Some((msgs, hwm, true, live_primary)))
                        }
                    } else {
                        Ok(None)
                    }
                }
                Err(e) => Err(e),
            }
        };

        // Fast hedged path across the first two live replicas when enabled.
        if live_replicas.len() >= 2 && !self.hedge_delay.is_zero() {
            let (addr0, role0) = live_replicas[0].clone();
            let (addr1, role1) = live_replicas[1].clone();
            let f0 = self.read_from_en_with_reconnect(
                &addr0,
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                cold_s3_key,
            );
            tokio::pin!(f0);

            let fallback_start = tokio::select! {
                res0 = &mut f0 => {
                    let hwm_hint = res0.as_ref().ok().map(|(_, h, _)| *h);
                    match classify(&addr0, role0, res0) {
                        Ok(Some(out)) => return Ok(out),
                        Ok(None) => saw_empty_active_secondary = hwm_hint,
                        Err(e) => last_err = Some(e),
                    }
                    1usize
                }
                _ = tokio::time::sleep(self.hedge_delay) => {
                    let f1 = self.read_from_en_with_reconnect(
                        &addr1,
                        stream_id,
                        extent_id,
                        offset,
                        max_entries,
                        max_offset,
                        max_bytes,
                        cold_s3_key,
                    );
                    tokio::pin!(f1);
                    tokio::select! {
                        res0 = &mut f0 => {
                            let hwm0 = res0.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr0, role0, res0) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm0,
                                Err(e) => last_err = Some(e),
                            }
                            let res1 = f1.await;
                            let hwm1 = res1.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr1, role1, res1) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm1.or(saw_empty_active_secondary),
                                Err(e) => last_err = Some(e),
                            }
                        }
                        res1 = &mut f1 => {
                            let hwm1 = res1.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr1, role1, res1) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm1,
                                Err(e) => last_err = Some(e),
                            }
                            let res0 = f0.await;
                            let hwm0 = res0.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr0, role0, res0) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm0.or(saw_empty_active_secondary),
                                Err(e) => last_err = Some(e),
                            }
                        }
                    }
                    2usize
                }
            };

            for (addr, role) in &live_replicas[fallback_start..] {
                let res = self
                    .read_from_en_with_reconnect(
                        addr,
                        stream_id,
                        extent_id,
                        offset,
                        max_entries,
                        max_offset,
                        max_bytes,
                        cold_s3_key,
                    )
                    .await;
                let hwm_hint = res.as_ref().ok().map(|(_, h, _)| *h);
                match classify(addr, *role, res) {
                    Ok(Some(out)) => return Ok(out),
                    Ok(None) => {
                        saw_empty_active_secondary = hwm_hint.or(saw_empty_active_secondary)
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if let Some(hwm) = saw_empty_active_secondary {
                return Ok((Vec::new(), hwm, true, false));
            }
            return Err(last_err.unwrap_or_else(|| {
                InternalSnafu {
                    message: format!(
                        "hedged read failed on all replicas for stream {stream_id} extent {}",
                        extent_info.extent_id
                    ),
                }
                .build()
            }));
        }

        // Single-replica or hedging-disabled sequential path.
        for (addr, role) in &live_replicas {
            let res = self
                .read_from_en_with_reconnect(
                    addr,
                    stream_id,
                    extent_id,
                    offset,
                    max_entries,
                    max_offset,
                    max_bytes,
                    cold_s3_key,
                )
                .await;
            let hwm_hint = res.as_ref().ok().map(|(_, h, _)| *h);
            match classify(addr, *role, res) {
                Ok(Some(out)) => return Ok(out),
                Ok(None) => saw_empty_active_secondary = hwm_hint.or(saw_empty_active_secondary),
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(hwm) = saw_empty_active_secondary {
            return Ok((Vec::new(), hwm, true, false));
        }
        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!(
                    "no live replica available to read stream {stream_id} extent {}",
                    extent_info.extent_id
                ),
            }
            .build()
        }))
    }
}
