use std::time::Duration;

use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::errors::StorageError;
use common::types::{ErrorCode, ExtentId, ExtentPolicy, Offset, StorageClass};
use futures_util::future;
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::StreamManagerStore;
use crate::metadata::NodeRegistration;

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
            journal_enabled,
        ) = match &frame.variable_header {
            VariableHeader::Connect {
                request_id,
                node_id,
                addr,
                heartbeat_interval_ms,
                availability_zone,
                placement_group,
                incarnation_id,
                journal_enabled,
            } if !node_id.is_empty() && !addr.is_empty() => (
                *request_id,
                node_id.as_str(),
                addr.as_str(),
                *heartbeat_interval_ms,
                availability_zone.as_str(),
                placement_group.as_str(),
                *incarnation_id,
                *journal_enabled,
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

        let reg = NodeRegistration {
            node_id,
            addr,
            heartbeat_interval_ms: interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            journal_enabled,
        };
        match self.store.register_node_with_capabilities(&reg).await {
            Ok(()) => {
                let _ = self.en_pool.note_incarnation(addr, incarnation_id).await;
                self.node_addrs
                    .lock()
                    .insert(node_id.to_string(), addr.to_string());
                self.arena_reports.lock().remove(addr);
                self.scheduler.forget(node_id);
                self.clear_addr_suspect(addr);
                self.controller_wake.notify_one();
                self.transition_wake.notify_one();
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
        let (request_id, node_id, metrics, arena) = match &frame.variable_header {
            VariableHeader::Heartbeat {
                request_id,
                node_id,
                metrics,
                arena,
            } if !node_id.is_empty() => (*request_id, node_id.as_str(), metrics, *arena),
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
                let mut arena_hints = Vec::new();
                if let Some(addr) = addr {
                    self.clear_addr_suspect(&addr);
                    let mut reports = self.arena_reports.lock();
                    reports.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(30));
                    reports.insert(addr, (std::time::Instant::now(), arena));
                    arena_hints = reports
                        .iter()
                        .filter(|(_, (_, r))| r.limit != 0 && r.windows != 0)
                        .map(|(addr, (_, r))| common::types::ArenaHint {
                            addr: addr.clone(),
                            multiplier: r.multiplier(),
                        })
                        .collect();
                }
                Frame::new(
                    VariableHeader::HeartbeatAck {
                        request_id,
                        arena_hints,
                    },
                    self.scheduler.heartbeat(
                        node_id,
                        frame.payload.as_deref(),
                        metrics.available_memory_bytes,
                        metrics.total_memory_bytes,
                    ),
                )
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
                if let Some(addr) = self.node_addrs.lock().remove(node_id) {
                    self.arena_reports.lock().remove(&addr);
                }
                self.scheduler.forget(node_id);
                self.controller_wake.notify_one();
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

    /// CreateStream: declaratively persist desired stream metadata at `Epoch(0)`
    /// (`ActivationState::Pending`) and wake `StreamController` to place the initial
    /// replica set and register ExtentNodes asynchronously.
    ///
    /// Variable header carries `stream_name`, `replication_factor`, and `ExtentPolicy`.
    /// `replication_factor` must be >= 1; a value of 0 is rejected with an error.
    /// If `min_capacity=0`, the default of 8 MiB is used.
    /// If `max_capacity=0`, the default of 256 MiB is used.
    ///
    /// Response variable header carries `(request_id, stream_id)`.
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

        let writer_token = frame.writer_token();
        if writer_token > 0 && storage_class == StorageClass::Memory {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InvalidRequest,
                "managed WAL streams cannot use StorageClass::Memory",
                ExtentId(0),
            );
        }

        match self
            .store
            .create_stream_with_tokens(
                &stream_name,
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
                writer_token,
                frame.topic_token(),
            )
            .await
        {
            Ok((stream_id, _initial_transition)) => {
                info!(
                    "stream {stream_name} declared: stream_id={}, rf={}, min_capacity={}, max_capacity={}, cache={}, scale_factor={} (waking StreamController)",
                    stream_id,
                    replication_factor,
                    policy.min_capacity,
                    policy.max_capacity,
                    policy.cache,
                    policy.scale_factor
                );
                self.transition_wake.notify_one();
                Frame::new(
                    VariableHeader::CreateStreamResp {
                        request_id: frame.request_id(),
                        stream_id,
                    },
                    None,
                )
            }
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

    /// Close a broker topic provisioning create token (`Opcode::CloseTopicCreates`).
    pub(super) async fn handle_close_topic_creates(&self, frame: Frame) -> Frame {
        let (request_id, namespace_id, provision_seq) = match &frame.variable_header {
            VariableHeader::CloseTopicCreatesRequest {
                request_id,
                namespace_id,
                provision_seq,
            } => (*request_id, *namespace_id, *provision_seq),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InvalidRequest,
                    "invalid CloseTopicCreatesRequest frame",
                    ExtentId(0),
                );
            }
        };
        if provision_seq == 0 {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InvalidRequest,
                "provision_seq must be >= 1",
                ExtentId(0),
            );
        }
        match self
            .store
            .close_topic_creates(namespace_id, provision_seq)
            .await
        {
            Ok(()) => Frame::new(VariableHeader::CloseTopicCreatesResp { request_id }, None),
            Err(e) => {
                error!("close_topic_creates failed: {e}");
                Frame::error_from_request(&frame, e.wire_error_code(), &e.to_string(), ExtentId(0))
            }
        }
    }

    /// Managed WAL compare-and-advance writer fence (`Opcode::FenceWalWriter`).
    pub(super) async fn handle_fence_wal_writer(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, writer_token, expected_min_committed_end) =
            match &frame.variable_header {
                VariableHeader::FenceWalWriterRequest {
                    request_id,
                    stream_id,
                    writer_token,
                    expected_min_committed_end,
                } => (
                    *request_id,
                    *stream_id,
                    *writer_token,
                    *expected_min_committed_end,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InvalidRequest,
                        "invalid FenceWalWriterRequest frame",
                        ExtentId(0),
                    );
                }
            };

        match self
            .fence_wal_writer(stream_id, writer_token, expected_min_committed_end)
            .await
        {
            Ok((previous_epoch, sealed_epoch, committed_end, primary_addr)) => Frame::new(
                VariableHeader::FenceWalWriterResp {
                    request_id,
                    stream_id,
                    previous_epoch,
                    sealed_epoch,
                    committed_end,
                    writer_token,
                    primary_addr,
                },
                None,
            ),
            Err(e) => Frame::fence_wal_writer_resp_error(
                request_id,
                stream_id,
                e.wire_error_code(),
                &e.to_string(),
            ),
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

        let _permit = self.stream_gate.acquire(stream_id).await;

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

        // Collect all live replica addresses across any epoch (including never-Ready
        // Pending epochs) and all flushed S3 keys.
        // KB2-003: Fail closed if cleanup target enumeration fails so metadata is
        // never deleted while S3 keys / arenas remain unknown.
        let targets = match self.store.get_stream_cleanup_targets(stream_id).await {
            Ok(t) => t,
            Err(e) => {
                error!(
                    "delete_stream get_stream_cleanup_targets failed for stream {stream_id}: {e}"
                );
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("failed to enumerate cleanup targets before delete: {e}"),
                );
            }
        };

        let mut alive_addrs = targets.alive_replica_addrs;
        let s3_keys = targets.s3_keys;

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

        // Resolve stream_id and immutable stream spec: by name if FLAG_DESCRIBE_STREAM_BY_NAME, else by ID.
        let (stream_id, mut stream_row) = if let VariableHeader::DescribeStream {
            stream_name: Some(ref name),
            ..
        } = frame.variable_header
        {
            let name_str = String::from_utf8_lossy(name);
            match self.store.get_stream_by_name(&name_str).await {
                Ok(Some(row)) => (row.stream_id, Some(row)),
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
            (frame.stream_id(), None)
        };

        match self.store.describe_stream_extents(stream_id, count).await {
            Ok(extents) => {
                if stream_row.is_none() {
                    match self.store.get_stream(stream_id).await {
                        Ok(Some(row)) => stream_row = Some(row),
                        Ok(None) => {
                            return Frame::error_from_request(
                                &frame,
                                ErrorCode::UnknownStream,
                                &format!("stream {} not found", stream_id),
                                ExtentId(0),
                            );
                        }
                        Err(e) => {
                            error!("describe_stream get_stream failed: {e}");
                            return Frame::error_from_request(
                                &frame,
                                ErrorCode::InternalError,
                                &e.to_string(),
                                ExtentId(0),
                            );
                        }
                    }
                }
                let spec = stream_row.as_ref().map(|r| r.to_describe_spec());
                Frame::new(
                    VariableHeader::DescribeStreamResp {
                        request_id: frame.request_id(),
                        stream_id,
                        extents,
                    },
                    None,
                )
                .with_stream_spec(spec)
            }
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
