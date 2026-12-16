use std::collections::HashSet;
use std::time::Duration;

use bytes::Bytes;
use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::errors::StorageError;
use common::types::{ErrorCode, ExtentId, ExtentPolicy, INITIAL_STREAM_EPOCH, Offset, StreamId};
use futures_util::future;
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::StreamManagerStore;

impl StreamManagerStore {
    /// ExtentNode Connect: register node identity, process incarnation, and AZ / placement-group topology.
    pub(super) async fn handle_connect(&self, frame: Frame) -> Frame {
        let (
            request_id,
            node_id,
            addr,
            interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
        ) = match &frame.variable_header {
            VariableHeader::Connect {
                request_id,
                node_id,
                addr,
                heartbeat_interval_ms,
                availability_zone,
                placement_group,
                incarnation_id,
            } if !node_id.is_empty() && !addr.is_empty() => (
                *request_id,
                node_id.as_str(),
                addr.as_str(),
                *heartbeat_interval_ms,
                availability_zone.as_str(),
                placement_group.as_str(),
                *incarnation_id,
            ),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid Connect metadata: node_id and addr are required",
                    ExtentId(0),
                );
            }
        };

        match self
            .store
            .register_node_with_incarnation(
                node_id,
                addr,
                interval_ms,
                availability_zone,
                placement_group,
                incarnation_id,
            )
            .await
        {
            Ok(()) => {
                let incarnation_changed = self.en_pool.note_incarnation(addr, incarnation_id).await;
                self.node_addrs
                    .lock()
                    .insert(node_id.to_string(), addr.to_string());
                self.clear_addr_suspect(addr);
                if incarnation_changed {
                    self.heartbeat_wake.notify_one();
                }
                info!(
                    "ExtentNode registered: node_id={node_id}, addr={addr}, incarnation={incarnation_id}, interval={interval_ms}ms, az={availability_zone}, pg={placement_group}"
                );
                Frame::new(VariableHeader::ConnectAck { request_id }, None)
            }
            Err(e) => {
                error!("register_node failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// ExtentNode Heartbeat: update heartbeat timestamp and cache runtime metrics.
    pub(super) async fn handle_heartbeat(&self, frame: Frame) -> Frame {
        let (request_id, node_id, metrics) = match &frame.variable_header {
            VariableHeader::Heartbeat {
                request_id,
                node_id,
                metrics,
            } if !node_id.is_empty() => (*request_id, node_id.as_str(), metrics),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid Heartbeat metadata: node_id is required",
                    ExtentId(0),
                );
            }
        };

        match self
            .store
            .heartbeat_and_persist_metrics(node_id, metrics)
            .await
        {
            Ok(()) => {
                if self.suspects.has_entries() {
                    let cached_addr = self.node_addrs.lock().get(node_id).cloned();
                    let addr = match cached_addr {
                        Some(a) => Some(a),
                        None => self
                            .store
                            .resolve_node(node_id)
                            .await
                            .ok()
                            .flatten()
                            .map(|n| {
                                self.node_addrs
                                    .lock()
                                    .insert(node_id.to_string(), n.addr.clone());
                                n.addr
                            }),
                    };
                    if let Some(addr) = addr {
                        self.clear_addr_suspect(&addr);
                    }
                }
                Frame::new(VariableHeader::HeartbeatAck { request_id }, None)
            }
            Err(e) => {
                error!("update_heartbeat failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// ExtentNode Disconnect: mark node as dead, clean up metrics, stop allocating.
    pub(super) async fn handle_disconnect(&self, frame: Frame) -> Frame {
        let (request_id, node_id) = match &frame.variable_header {
            VariableHeader::Disconnect {
                request_id,
                node_id,
            } if !node_id.is_empty() => (*request_id, node_id.as_str()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid Disconnect metadata: node_id is required",
                    ExtentId(0),
                );
            }
        };

        match self.store.mark_node_dead(node_id).await {
            Ok(()) => {
                self.heartbeat_wake.notify_one();
                info!("ExtentNode disconnected: node_id={node_id}");
                Frame::new(VariableHeader::DisconnectAck { request_id }, None)
            }
            Err(e) => {
                error!("mark_node_dead on disconnect failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// CreateStream: create stream in metadata, allocate initial extent replica set, notify ExtentNodes.
    ///
    /// Variable header carries stream_name, replication_factor, and extent_capacity.
    /// `replication_factor` must be >= 1; a value of 0 is rejected with an error.
    /// If min_extent_capacity=0, the default of 8 MiB is used.
    /// If max_extent_capacity=0, the default of 256 MiB is used.
    ///
    /// Response variable header carries primary_addr.
    #[fastrace::trace(name = "sm.create_stream")]
    pub(super) async fn handle_create_stream(&self, frame: Frame) -> Frame {
        let (stream_name, replication_factor, storage_class, timestamp_type, policy) =
            match &frame.variable_header {
                VariableHeader::CreateStream {
                    stream_name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    ..
                } => (
                    String::from_utf8_lossy(stream_name).to_string(),
                    *replication_factor,
                    *storage_class,
                    *timestamp_type,
                    *policy,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InvalidRequest,
                        "invalid CreateStream frame",
                        ExtentId(0),
                    );
                }
            };

        // Streams must be created with a concrete replication factor. The
        // wire protocol reserves 0 as an error sentinel now that the server
        // no longer carries a default RF.
        if replication_factor == 0 {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InvalidRequest,
                "replication_factor must be >= 1",
                ExtentId(0),
            );
        }

        // Use defaults if client sends 0 values.
        let min_capacity = if policy.min_capacity == 0 {
            DEFAULT_MIN_EXTENT_CAPACITY
        } else {
            policy.min_capacity
        };
        let max_capacity = if policy.max_capacity == 0 {
            DEFAULT_MAX_EXTENT_CAPACITY
        } else {
            policy.max_capacity
        };
        if min_capacity < common::config::MIN_EXTENT_CAPACITY_FLOOR
            || max_capacity > DEFAULT_MAX_EXTENT_CAPACITY
            || min_capacity > max_capacity
        {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InvalidRequest,
                &format!(
                    "invalid extent capacity bounds: min={min_capacity}, max={max_capacity} (must satisfy {} <= min <= max <= {})",
                    common::config::MIN_EXTENT_CAPACITY_FLOOR,
                    DEFAULT_MAX_EXTENT_CAPACITY,
                ),
                ExtentId(0),
            );
        }
        let policy = ExtentPolicy {
            cache: if policy.cache == 0 {
                DEFAULT_CACHE_EXTENTS
            } else {
                policy.cache
            },
            min_capacity,
            max_capacity,
            scale_factor: if policy.scale_factor == 0 {
                DEFAULT_EXTENT_GROWTH_FACTOR
            } else {
                policy.scale_factor
            },
            enable_extent_pool: policy.enable_extent_pool,
        };

        let result = async {
            // 1. Pick nodes BEFORE touching MySQL so insufficient capacity never
            //    reserves a stream name.
            let rf = replication_factor as usize;
            let nodes = self.allocator.pick_nodes(rf, rf).await?;
            let replicas: Vec<(String, u8)> = nodes
                .iter()
                .enumerate()
                .map(|(i, n)| (n.addr.clone(), i as u8))
                .collect();
            let node_addrs: Vec<String> = replicas.iter().map(|(addr, _)| addr.clone()).collect();

            // 2. Atomically create stream + sequence + initial extent + replica rows
            //    and pre-claim the initial transition in `Registering`.
            let (stream_id, extent_id, claimed_transition) = self
                .store
                .create_stream_with_initial_extent_claimed(
                    &stream_name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    0,
                    &replicas,
                    INITIAL_STREAM_EPOCH,
                    "create_stream",
                )
                .await?;

            info!(
                "extent {} allocated for stream {}: replicas={:?}",
                extent_id, stream_id, node_addrs
            );

            // 3. Drive the pre-claimed initial transition directly (RegisterExtent
            //    on all replicas -> Ready). If registration fails, roll back the
            //    metadata so the stream name is not left orphaned.
            let initial_primary = replicas[0].0.clone();
            let ready_result: Result<(common::types::Epoch, String), StorageError> =
                if let Some(claimed) = claimed_transition {
                    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(1800);
                    let config = common::types::StreamConfig {
                        stream_id,
                        replication_factor: replicas.len() as u8,
                        epoch: INITIAL_STREAM_EPOCH,
                        storage_class,
                        timestamp_type,
                        policy,
                    };
                    match self
                        .drive_preclaimed_transition_until(
                            &claimed,
                            super::epoch_reconciler::PreclaimedRegInputs {
                                config,
                                extent_id,
                                start_offset: 0,
                                replicas,
                                bootstrap: crate::metadata::EpochBootstrap::default(),
                            },
                            "create_stream",
                            deadline,
                        )
                        .await
                    {
                        Ok(super::epoch_reconciler::DriveOutcome::Activated(_)) => {
                            Ok((INITIAL_STREAM_EPOCH, initial_primary))
                        }
                        Ok(super::epoch_reconciler::DriveOutcome::Superseded(latest)) => {
                            self.ensure_epoch_primary_ready_until(stream_id, latest, deadline)
                                .await
                        }
                        Ok(super::epoch_reconciler::DriveOutcome::Waiting) => {
                            self.ensure_epoch_primary_ready_until(
                                stream_id,
                                INITIAL_STREAM_EPOCH,
                                deadline,
                            )
                            .await
                        }
                        Ok(super::epoch_reconciler::DriveOutcome::Failed(e)) => Err(e),
                        Err(e) => Err(e),
                    }
                } else {
                    self.ensure_epoch_primary_ready(stream_id, INITIAL_STREAM_EPOCH)
                        .await
                };

            let (effective_epoch, primary_addr) = match ready_result {
                Ok(res) => res,
                Err(e) => {
                    warn!(
                        "initial epoch registration failed for extent {} of stream {}: {e}; cleaning up metadata",
                        extent_id, stream_id
                    );
                    if let Err(cleanup_err) = self.store.delete_stream(stream_id).await {
                        error!(
                            "failed to clean up stream {} after registration failure: {cleanup_err}",
                            stream_id
                        );
                    }
                    return Err(e);
                }
            };
            let effective_extent_id = if effective_epoch != INITIAL_STREAM_EPOCH {
                self.store
                    .get_latest_extent_at_epoch(stream_id, effective_epoch)
                    .await
                    .ok()
                    .flatten()
                    .map(|ext| ext.extent_id)
                    .unwrap_or(extent_id)
            } else {
                extent_id
            };

            info!(
                "stream {stream_name} created: stream_id={}, extent_id={}, epoch={}, primary={primary_addr}, min_capacity={}, max_capacity={}, cache={}, scale_factor={}",
                stream_id,
                effective_extent_id,
                effective_epoch,
                policy.min_capacity,
                policy.max_capacity,
                policy.cache,
                policy.scale_factor
            );

            Ok::<(StreamId, ExtentId, common::types::Epoch, String), StorageError>((
                stream_id,
                effective_extent_id,
                effective_epoch,
                primary_addr,
            ))
        }
        .await;

        match result {
            Ok((stream_id, extent_id, epoch, primary_addr)) => Frame::new(
                VariableHeader::CreateStreamResp {
                    request_id: frame.request_id(),
                    stream_id,
                    extent_id,
                    epoch,
                    primary_addr: Bytes::from(primary_addr),
                },
                None,
            ),
            Err(e @ StorageError::StreamAlreadyExists { .. }) => {
                warn!("create_stream rejected (duplicate stream name): {e}");
                Frame::error_from_request(&frame, e.wire_error_code(), &e.to_string(), ExtentId(0))
            }
            Err(e) => {
                error!("create_stream failed: {e}");
                Frame::error_from_request(&frame, e.wire_error_code(), &e.to_string(), ExtentId(0))
            }
        }
    }

    /// QueryOffset on StreamManager: return the total logical end offset for a stream.
    pub(super) async fn handle_query_offset(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();

        match self.store.get_stream(stream_id).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::UnknownStream,
                    &format!("stream {} not found", stream_id),
                    ExtentId(0),
                );
            }
            Err(e) => {
                error!("query_offset stream lookup failed: {e}");
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                );
            }
        }

        let result = async {
            let extents = self.store.get_extents(stream_id).await?;
            if extents.is_empty() {
                return Ok(Offset(0));
            }
            let last = &extents[extents.len() - 1];
            Ok::<Offset, StorageError>(Offset(last.end_offset))
        }
        .await;

        match result {
            Ok(offset) => Frame::new(
                VariableHeader::QueryOffsetResp {
                    request_id: frame.request_id(),
                    stream_id,
                    offset,
                },
                None,
            ),
            Err(e) => {
                error!("query_offset failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    // ── Management API handlers ──

    /// DeleteStream: evict replica RAM and flushed S3 objects across ExtentNodes, then remove metadata (`KB-004`).
    #[fastrace::trace(name = "sm.delete_stream")]
    pub(super) async fn handle_delete_stream(&self, frame: Frame) -> Frame {
        let (request_id, stream_id) = match &frame.variable_header {
            VariableHeader::DeleteStream {
                request_id,
                stream_id,
                ..
            } => (*request_id, *stream_id),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid DeleteStream frame",
                    ExtentId(0),
                );
            }
        };

        match self.store.get_stream(stream_id).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {stream_id} not found"),
                );
            }
            Err(e) => {
                error!("delete_stream get_stream failed: {e}");
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &e.to_string(),
                );
            }
        }

        // Collect all alive replica addresses and all flushed S3 keys across every extent.
        // KB2-003: Fail closed if describe fails so metadata is never deleted while S3 keys / arenas remain unknown.
        let extents = match self.store.describe_stream_extents(stream_id, 0).await {
            Ok(exts) => exts,
            Err(e) => {
                error!("delete_stream describe_stream_extents failed for stream {stream_id}: {e}");
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("failed to enumerate extents before delete: {e}"),
                );
            }
        };

        let mut alive_addrs: Vec<String> = Vec::new();
        let mut seen_addrs: HashSet<String> = HashSet::new();
        let mut s3_keys: Vec<String> = Vec::new();
        for ext in extents {
            if let Some(key) = ext.s3_key
                && !key.is_empty()
            {
                s3_keys.push(key);
            }
            for r in ext.replicas {
                if r.is_alive && seen_addrs.insert(r.node_addr.clone()) {
                    alive_addrs.push(r.node_addr);
                }
            }
        }

        // If S3 objects exist but no historical replica is alive, delegate S3 deletion to any alive EN.
        if !s3_keys.is_empty() && alive_addrs.is_empty() {
            match self.store.get_alive_nodes().await {
                Ok(nodes) if !nodes.is_empty() => {
                    alive_addrs.push(nodes[0].addr.clone());
                }
                Ok(_) => {
                    return Frame::delete_stream_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::InternalError,
                        "cannot delete flushed S3 objects: no alive ExtentNode available",
                    );
                }
                Err(e) => {
                    return Frame::delete_stream_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::InternalError,
                        &format!("failed to look up alive nodes for S3 delete: {e}"),
                    );
                }
            }
        }

        // Dispatch DeleteStream to every alive replica and verify ALL replicas & S3 deletes succeeded
        // BEFORE deleting MySQL metadata (`KB2-003`).
        if !alive_addrs.is_empty() {
            let pool = self.en_pool.clone();
            let futs: Vec<_> = alive_addrs
                .into_iter()
                .enumerate()
                .map(|(idx, addr)| {
                    let pool = pool.clone();
                    let keys_for_node = if idx == 0 {
                        s3_keys.clone()
                    } else {
                        Vec::new()
                    };
                    async move {
                        let req = Frame::new(
                            VariableHeader::DeleteStream {
                                request_id: pool.alloc_request_id(),
                                stream_id,
                                s3_keys: keys_for_node,
                            },
                            None,
                        );
                        match tokio::time::timeout(
                            Duration::from_secs(10),
                            pool.send_request(&addr, req),
                        )
                        .await
                        {
                            Ok(Ok(resp)) if !resp.is_error_response() => Ok(()),
                            Ok(Ok(resp)) => Err(format!(
                                "ExtentNode {addr} rejected DeleteStream: {}",
                                resp.error_message()
                            )),
                            Ok(Err(e)) => {
                                Err(format!("ExtentNode {addr} DeleteStream RPC failed: {e}"))
                            }
                            Err(_) => Err(format!("ExtentNode {addr} DeleteStream timed out")),
                        }
                    }
                })
                .collect();
            let outcomes = future::join_all(futs).await;
            if let Some(err_msg) = outcomes.into_iter().find_map(Result::err) {
                error!(
                    "delete_stream({stream_id}) replica/S3 cleanup failed (keeping MySQL metadata for retry): {err_msg}"
                );
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &err_msg,
                );
            }
        }

        match self.store.delete_stream(stream_id).await {
            Ok(()) => {
                info!("deleted stream {stream_id}");
                Frame::new(
                    VariableHeader::DeleteStreamResp {
                        request_id,
                        stream_id,
                    },
                    None,
                )
            }
            Err(e) => {
                error!("delete_stream failed for stream {stream_id}: {e}");
                Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &e.to_string(),
                )
            }
        }
    }

    /// DescribeStream: return extent metadata with replica info and node liveness.
    ///
    /// When FLAG_DESCRIBE_STREAM_BY_NAME is set, resolves stream_name from the variable
    /// header to a StreamId first. Otherwise uses stream_id from the header directly.
    ///
    /// Response: DescribeStreamResp with encoded Vec<ExtentInfo>
    #[fastrace::trace(name = "sm.describe_stream")]
    pub(super) async fn handle_describe_stream(&self, frame: Frame) -> Frame {
        let count = frame.count();

        // Resolve stream_id: by name if FLAG_DESCRIBE_STREAM_BY_NAME, else from header.
        let stream_id = if let VariableHeader::DescribeStream {
            stream_name: Some(ref name),
            ..
        } = frame.variable_header
        {
            let name_str = String::from_utf8_lossy(name);
            match self.store.get_stream_by_name(&name_str).await {
                Ok(Some(row)) => row.stream_id,
                Ok(None) => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::UnknownStream,
                        &format!("stream not found: {name_str}"),
                        ExtentId(0),
                    );
                }
                Err(e) => {
                    error!("get_stream_by_name failed: {e}");
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        &e.to_string(),
                        ExtentId(0),
                    );
                }
            }
        } else {
            frame.stream_id()
        };

        match self.store.describe_stream_extents(stream_id, count).await {
            Ok(extents) => Frame::new(
                VariableHeader::DescribeStreamResp {
                    request_id: frame.request_id(),
                    stream_id,
                    extents,
                },
                None,
            ),
            Err(e) => {
                error!("describe_stream failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// DescribeExtent: return a single extent's metadata with replica info and node liveness.
    ///
    /// Payload: [extent_id:u32]
    /// Response: DescribeExtentResp with encoded Vec<ExtentInfo> (length 1)
    pub(super) async fn handle_describe_extent(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();
        let extent_id = frame.extent_id();

        match self.store.describe_extent(stream_id, extent_id).await {
            Ok(Some(info)) => Frame::new(
                VariableHeader::DescribeExtentResp {
                    request_id: frame.request_id(),
                    stream_id,
                    extents: vec![info],
                },
                None,
            ),
            Ok(None) => Frame::error_from_request(
                &frame,
                ErrorCode::UnknownStream,
                &format!(
                    "extent not found: stream={}, extent={}",
                    stream_id, extent_id
                ),
                ExtentId(0),
            ),
            Err(e) => {
                error!("describe_extent failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// Seek: resolve a logical offset to the extent that contains it.
    ///
    /// Uses the frame header's offset field as the target offset (no payload needed).
    /// Response: SeekResp with encoded Vec<ExtentInfo> (length 1).
    pub(super) async fn handle_seek(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();
        let offset = frame.offset().0;

        match self.store.seek_extent(stream_id, offset).await {
            Ok(Some(info)) => Frame::new(
                VariableHeader::SeekResp {
                    request_id: frame.request_id(),
                    stream_id,
                    offset: Offset(offset),
                    extents: vec![info],
                },
                None,
            ),
            Ok(None) => Frame::error_from_request(
                &frame,
                ErrorCode::InvalidOffset,
                &format!(
                    "no extent contains offset {} for stream {:?}",
                    offset, stream_id
                ),
                ExtentId(0),
            ),
            Err(e) => {
                error!("seek failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// SeekTimestamp (0x36): resolve a target millisecond timestamp to either an
    /// immediate exact offset or the candidate `ExtentInfo` (sealed/flushed/active).
    #[fastrace::trace(name = "sm.seek_timestamp")]
    pub(super) async fn handle_seek_timestamp(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, timestamp_ms) = match &frame.variable_header {
            VariableHeader::SeekTimestamp {
                request_id,
                stream_id,
                timestamp_ms,
            } => (*request_id, *stream_id, *timestamp_ms),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid SeekTimestamp frame",
                    ExtentId(0),
                );
            }
        };

        match self.store.seek_timestamp(stream_id, timestamp_ms).await {
            Ok(Some(res)) => Frame::new(
                VariableHeader::SeekTimestampResp {
                    request_id,
                    stream_id,
                    timestamp_ms,
                    trim_offset: res.trim_offset,
                    exact_match: res.exact_match,
                    extents: res.extents,
                },
                None,
            ),
            Ok(None) => Frame::seek_timestamp_resp_error(
                request_id,
                stream_id,
                timestamp_ms,
                ErrorCode::UnknownStream,
                &format!("stream {} not found", stream_id),
            ),
            Err(e) => {
                error!("seek_timestamp failed: {e}");
                Frame::seek_timestamp_resp_error(
                    request_id,
                    stream_id,
                    timestamp_ms,
                    ErrorCode::InternalError,
                    &e.to_string(),
                )
            }
        }
    }
}
