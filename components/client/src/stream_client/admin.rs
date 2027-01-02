use std::time::Duration;

use bytes::Bytes;
use common::errors::{InternalSnafu, InvalidFrameSnafu, StorageError};
use common::types::{
    Epoch, EpochTransitionInfo, ExtentId, ExtentInfo, ExtentPolicy, ExtentState, IsolateMode,
    NodeDetail, NodeMetrics, NodeState, Offset, Opcode, RepairStreamItem, StorageClass, StreamId,
};
use rpc::frame::{Frame, VariableHeader};

use super::{SmRpcError, StreamClient};
use crate::SeekTimestampResolution;

impl StreamClient {
    // ── Lifecycle operations (ExtentNode -> StreamManager) ──

    /// Send Connect to StreamManager to register an ExtentNode with optional AZ and placement-group topology.
    pub async fn connect_extent_node(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
    ) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::Connect {
                request_id: self.alloc_request_id(),
                node_id: node_id.to_string(),
                addr: addr.to_string(),
                heartbeat_interval_ms,
                availability_zone: availability_zone.to_string(),
                placement_group: placement_group.to_string(),
                incarnation_id: 0,
                journal_enabled: false,
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::ConnectAck { .. } => Ok(()),
            other => Err(InvalidFrameSnafu {
                message: format!("expected ConnectAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Send Heartbeat to StreamManager with runtime metrics.
    pub async fn heartbeat(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::Heartbeat {
                request_id: self.alloc_request_id(),
                node_id: node_id.to_string(),
                metrics: *metrics,
                arena: common::types::ArenaReport::default(),
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::HeartbeatAck { .. } => Ok(()),
            other => Err(InvalidFrameSnafu {
                message: format!("expected HeartbeatAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Send Disconnect to StreamManager.
    pub async fn disconnect_extent_node(&self, node_id: &str) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::Disconnect {
                request_id: self.alloc_request_id(),
                node_id: node_id.to_string(),
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::DisconnectAck { .. } => Ok(()),
            other => Err(InvalidFrameSnafu {
                message: format!("expected DisconnectAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    // ── Control operations (StreamManager) ──

    /// Seal a stream by epoch on the StreamManager.
    ///
    /// The SM looks up the active extent at this epoch, seals it via EN quorum,
    /// bumps epoch, and allocates a new extent on the surviving (or new) replica set.
    ///
    /// Returns `(new_epoch, new_primary_addr)`.
    /// Compare-and-advance a managed WAL stream's durable `writer_token` on StreamManager.
    pub async fn fence_wal_writer(
        &self,
        stream_id: StreamId,
        writer_token: u64,
        expected_min_committed_end: u64,
    ) -> Result<crate::WalFenceProof, StorageError> {
        self.fence_wal_writer_classified(
            stream_id,
            writer_token,
            expected_min_committed_end,
            self.request_timeout,
        )
        .await
        .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn fence_wal_writer_classified(
        &self,
        stream_id: StreamId,
        writer_token: u64,
        expected_min_committed_end: u64,
        timeout: Duration,
    ) -> Result<crate::WalFenceProof, SmRpcError> {
        let req = Frame::new(
            VariableHeader::FenceWalWriterRequest {
                request_id: self.alloc_request_id(),
                stream_id,
                writer_token,
                expected_min_committed_end,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        match &resp.variable_header {
            VariableHeader::FenceWalWriterResp {
                stream_id,
                previous_epoch,
                sealed_epoch,
                committed_end,
                writer_token,
                primary_addr,
                ..
            } => Ok(crate::WalFenceProof {
                stream_id: *stream_id,
                previous_epoch: *previous_epoch,
                sealed_epoch: *sealed_epoch,
                committed_end: *committed_end,
                writer_token: *writer_token,
                primary_addr: primary_addr.clone(),
            }),
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected FenceWalWriterResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
        }
    }

    pub async fn seal(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        self.seal_classified(stream_id, epoch, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn seal_classified(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        timeout: Duration,
    ) -> Result<(Epoch, String), SmRpcError> {
        let req = Frame::new(
            VariableHeader::SealStreamManagerRequest {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        if resp.opcode() != Opcode::SealStreamManager {
            return Err(SmRpcError::ServerOrProtocol(
                InternalSnafu {
                    message: format!("expected SealStreamManagerResp, got {:?}", resp.opcode()),
                }
                .build(),
            ));
        }

        if let VariableHeader::SealStreamManagerResp {
            new_epoch,
            primary_addr,
            ..
        } = &resp.variable_header
        {
            let addr = String::from_utf8_lossy(primary_addr).to_string();
            if !addr.is_empty() {
                self.cache_primary(stream_id, &addr).await;
            }
            Ok((*new_epoch, addr))
        } else {
            Err(SmRpcError::ServerOrProtocol(
                InternalSnafu {
                    message: "unexpected variable header in SealStreamManagerResp",
                }
                .build(),
            ))
        }
    }

    // ── Management operations (StreamManager) ──

    /// Describe a stream's extents with replica info and node liveness.
    ///
    /// - `count = 0`: return all extents (latest to earliest).
    /// - `count = 1`: return the latest (active/mutable) extent only.
    /// - `count = N`: return at most N extents from latest to earliest.
    pub async fn describe_stream(
        &self,
        stream_id: StreamId,
        count: u32,
        timeout: Duration,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        self.describe_stream_classified(stream_id, count, timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn describe_stream_classified(
        &self,
        stream_id: StreamId,
        count: u32,
        timeout: Duration,
    ) -> Result<Vec<ExtentInfo>, SmRpcError> {
        let req = Frame::new(
            VariableHeader::DescribeStream {
                request_id: self.alloc_request_id(),
                stream_id,
                count,
                stream_name: None,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        let extents = match resp.variable_header {
            VariableHeader::DescribeStreamResp { extents, .. } => extents,
            other => {
                return Err(SmRpcError::ServerOrProtocol(
                    InvalidFrameSnafu {
                        message: format!("expected DescribeStreamResp, got {:?}", other.opcode()),
                    }
                    .build(),
                ));
            }
        };
        self.cache_primary_from_extents(stream_id, &extents).await;
        Ok(extents)
    }

    /// Delete a stream and its metadata from StreamManager.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        self.delete_stream_classified(stream_id, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn delete_stream_classified(
        &self,
        stream_id: StreamId,
        timeout: Duration,
    ) -> Result<(), SmRpcError> {
        let req = Frame::new(
            VariableHeader::DeleteStream {
                request_id: self.alloc_request_id(),
                stream_id,
                s3_keys: Vec::new(),
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        match resp.variable_header {
            VariableHeader::DeleteStreamResp { .. } => {
                self.primary_cache.lock().await.remove(&stream_id);
                Ok(())
            }
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected DeleteStreamResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
        }
    }

    /// Describe a single extent with replica info and node liveness.
    pub async fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<ExtentInfo, StorageError> {
        let req = Frame::new(
            VariableHeader::DescribeExtent {
                request_id: self.alloc_request_id(),
                stream_id,
                extent_id,
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        let extents = match resp.variable_header {
            VariableHeader::DescribeExtentResp { extents, .. } => extents,
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected DescribeExtentResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };
        extents.into_iter().next().ok_or_else(|| {
            InternalSnafu {
                message: "DescribeExtent response returned empty result",
            }
            .build()
        })
    }

    /// Seek: resolve a logical stream offset to the extent that contains it.
    ///
    /// Returns the `ExtentInfo` for the extent covering `offset`, including replica
    /// addresses so the caller knows which extent node(s) to read from.
    pub async fn seek(
        &self,
        stream_id: StreamId,
        offset: Offset,
    ) -> Result<ExtentInfo, StorageError> {
        self.seek_classified(stream_id, offset, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn seek_classified(
        &self,
        stream_id: StreamId,
        offset: Offset,
        timeout: Duration,
    ) -> Result<ExtentInfo, SmRpcError> {
        let req = Frame::new(
            VariableHeader::Seek {
                request_id: self.alloc_request_id(),
                stream_id,
                offset,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        let extents = match resp.variable_header {
            VariableHeader::SeekResp { extents, .. } => extents,
            other => {
                return Err(SmRpcError::ServerOrProtocol(
                    InvalidFrameSnafu {
                        message: format!("expected SeekResp, got {:?}", other.opcode()),
                    }
                    .build(),
                ));
            }
        };
        extents.into_iter().next().ok_or_else(|| {
            SmRpcError::ServerOrProtocol(
                InternalSnafu {
                    message: "Seek response returned empty result",
                }
                .build(),
            )
        })
    }

    /// SeekTimestamp: resolve a target millisecond timestamp against StreamManager metadata.
    pub async fn seek_timestamp(
        &self,
        stream_id: StreamId,
        timestamp_ms: u64,
    ) -> Result<SeekTimestampResolution, StorageError> {
        self.seek_timestamp_classified(stream_id, timestamp_ms, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn seek_timestamp_classified(
        &self,
        stream_id: StreamId,
        timestamp_ms: u64,
        timeout: Duration,
    ) -> Result<SeekTimestampResolution, SmRpcError> {
        let req = Frame::new(
            VariableHeader::SeekTimestamp {
                request_id: self.alloc_request_id(),
                stream_id,
                timestamp_ms,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        match resp.variable_header {
            VariableHeader::SeekTimestampResp {
                trim_offset,
                exact_match,
                extents,
                ..
            } => Ok(SeekTimestampResolution {
                trim_offset,
                exact_match,
                extents,
            }),
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected SeekTimestampResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
        }
    }

    /// Describe one ExtentNode (by `node_id` or `addr`) or all registered nodes (`target = None`).
    pub async fn describe_node(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<NodeDetail>, StorageError> {
        self.describe_node_classified(target, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn describe_node_classified(
        &self,
        target: Option<&str>,
        timeout: Duration,
    ) -> Result<Vec<NodeDetail>, SmRpcError> {
        let req = Frame::new(
            VariableHeader::DescribeNode {
                request_id: self.alloc_request_id(),
                target: target.map(str::to_owned),
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        match resp.variable_header {
            VariableHeader::DescribeNodeResp { nodes, .. } => Ok(nodes),
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected DescribeNodeResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
        }
    }

    /// Describe a stream's persisted epoch-transition rows (newest first,
    /// capped at `limit`) for seal state-machine diagnosis.
    pub async fn describe_transitions(
        &self,
        stream_id: StreamId,
        limit: u32,
    ) -> Result<Vec<EpochTransitionInfo>, StorageError> {
        let req = Frame::new(
            VariableHeader::DescribeTransitions {
                request_id: self.alloc_request_id(),
                stream_id,
                limit,
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::DescribeTransitionsResp { transitions, .. } => Ok(transitions),
            other => Err(InvalidFrameSnafu {
                message: format!("expected DescribeTransitionsResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Minimum RPC timeout budgeted for `RepairStream` (`0x42`), matching
    /// StreamManager's 30s leader-forwarding floor in `router.rs`.
    pub const MIN_REPAIR_STREAM_TIMEOUT: Duration = Duration::from_secs(30);

    /// Allow at least the StreamManager forwarding budget unless the caller
    /// explicitly chooses a different timeout for [`Self::repair_stream`].
    pub fn default_repair_timeout(&self) -> Duration {
        self.request_timeout.max(Self::MIN_REPAIR_STREAM_TIMEOUT)
    }

    /// Inspect (`dry_run = true`) or force-seal (`accept_data_loss = true`) one
    /// stream or all stuck streams (`all_stuck = true`) that lost both Primary
    /// and intersecting Secondary seal quorum.
    /// Use [`Self::default_repair_timeout`] for the normal forwarding budget.
    pub async fn repair_stream(
        &self,
        stream_id: StreamId,
        stream_name: Option<&str>,
        all_stuck: bool,
        dry_run: bool,
        accept_data_loss: bool,
        timeout: Duration,
    ) -> Result<Vec<RepairStreamItem>, StorageError> {
        let req = Frame::new(
            VariableHeader::RepairStream {
                request_id: self.alloc_request_id(),
                stream_id,
                stream_name: stream_name.map(str::to_owned),
                all_stuck,
                dry_run,
                accept_data_loss,
            },
            None,
        );
        let resp = self.send_frame(req, timeout).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::RepairStreamResp { results, .. } => Ok(results),
            other => Err(InvalidFrameSnafu {
                message: format!("expected RepairStreamResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Declaratively isolate an ExtentNode (`Alive -> Draining`) with an explicit [`IsolateMode`]
    /// (`Planned` for rolling upgrades / maintenance, or `Panic` for Spot reclaim /
    /// emergency drains with `SealedOnly` durability safety nets and peer S3 offload).
    ///
    /// Persists the desired `Draining` state + `drain_mode` on StreamManager, wakes
    /// `NodeController`, and returns the node's current [`NodeDetail`] immediately.
    pub async fn isolate_node(
        &self,
        target: &str,
        mode: IsolateMode,
    ) -> Result<NodeDetail, StorageError> {
        let req = Frame::new(
            VariableHeader::IsolateNode {
                request_id: self.alloc_request_id(),
                target: target.to_owned(),
                mode,
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::IsolateNodeResp { node, .. } => Ok(node),
            other => Err(InvalidFrameSnafu {
                message: format!("expected IsolateNodeResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Poll `DescribeNode` until `target` finishes draining
    /// (`state == Draining && active_primary_count == 0 && drain_safe`).
    ///
    /// Fails immediately if the node transitions to `Dead` or returns to `Alive`
    /// before draining completes, or if `timeout` elapses.
    pub async fn wait_node_drained(
        &self,
        target: &str,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<NodeDetail, StorageError> {
        let deadline = std::time::Instant::now() + timeout;
        let step = poll_interval.max(Duration::from_millis(20));
        loop {
            let mut nodes = self.describe_node(Some(target)).await?;
            let node = nodes.pop().ok_or_else(|| {
                InternalSnafu {
                    message: format!("extent node '{target}' not found while waiting for drain"),
                }
                .build()
            })?;
            match node.state {
                NodeState::Draining if node.is_drain_complete() => {
                    return Ok(node);
                }
                NodeState::Dead => {
                    return Err(InternalSnafu {
                        message: format!(
                            "node '{}' transitioned to Dead before drain completed (at_risk_sealed_s3={})",
                            node.node_id, node.at_risk_immutable_s3_count
                        ),
                    }
                    .build());
                }
                NodeState::Alive => {
                    return Err(InternalSnafu {
                        message: format!(
                            "node '{}' returned to Alive before drain completed",
                            node.node_id
                        ),
                    }
                    .build());
                }
                _ => {}
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(InternalSnafu {
                    message: format!(
                        "timed out waiting for node '{}' to finish draining after {}ms \
                         (active_primaries={}, active_secondaries={}, unflushed_s3={}, drain_safe={})",
                        node.node_id,
                        timeout.as_millis(),
                        node.active_primary_count,
                        node.active_secondary_count,
                        node.unflushed_immutable_s3_count,
                        node.drain_safe,
                    ),
                }
                .build());
            }
            tokio::time::sleep(step.min(deadline - now)).await;
        }
    }

    /// Return a `Draining` ExtentNode back to `Alive`.
    pub async fn unisolate_node(&self, target: &str) -> Result<NodeDetail, StorageError> {
        let req = Frame::new(
            VariableHeader::UnisolateNode {
                request_id: self.alloc_request_id(),
                target: target.to_owned(),
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::UnisolateNodeResp { node, .. } => Ok(node),
            other => Err(InvalidFrameSnafu {
                message: format!("expected UnisolateNodeResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Report stalled/quarantined minority Secondary replica(s) on an `RF >= 3`
    /// stream to StreamManager for proactive epoch healing (`HealReplica`, `0x1D`).
    pub async fn heal_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        stalled_addrs: Vec<String>,
    ) -> Result<(Epoch, common::types::HealReplicaAction), StorageError> {
        let req = Frame::new(
            VariableHeader::HealReplica {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
                stalled_addrs,
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::HealReplicaResp {
                new_epoch, action, ..
            } => Ok((new_epoch, action)),
            other => Err(InvalidFrameSnafu {
                message: format!("expected HealReplicaResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    // ── High-level operations ──

    /// Describe a stream by name, returning the resolved StreamId and extent info.
    pub async fn describe_stream_by_name(
        &self,
        name: &str,
        count: u32,
    ) -> Result<(StreamId, Vec<ExtentInfo>), StorageError> {
        self.describe_stream_by_name_classified(name, count, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn describe_stream_spec_by_name_classified(
        &self,
        name: &str,
        count: u32,
        timeout: Duration,
    ) -> Result<
        (
            StreamId,
            Option<common::topic_fence::StreamDescribeSpec>,
            Vec<ExtentInfo>,
        ),
        SmRpcError,
    > {
        let req = Frame::new(
            VariableHeader::DescribeStream {
                request_id: self.alloc_request_id(),
                stream_id: StreamId(0),
                count,
                stream_name: Some(Bytes::from(name.to_owned())),
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        let spec = resp.stream_spec();
        let (stream_id, extents) = match resp.variable_header {
            VariableHeader::DescribeStreamResp {
                stream_id, extents, ..
            } => (stream_id, extents),
            other => {
                return Err(SmRpcError::ServerOrProtocol(
                    InvalidFrameSnafu {
                        message: format!("expected DescribeStreamResp, got {:?}", other.opcode()),
                    }
                    .build(),
                ));
            }
        };
        self.cache_primary_from_extents(stream_id, &extents).await;
        Ok((stream_id, spec, extents))
    }

    pub(crate) async fn close_topic_creates_classified(
        &self,
        namespace_id: [u8; 16],
        provision_seq: u64,
        timeout: Duration,
    ) -> Result<(), SmRpcError> {
        let req = Frame::new(
            VariableHeader::CloseTopicCreatesRequest {
                request_id: self.alloc_request_id(),
                namespace_id,
                provision_seq,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        match resp.variable_header {
            VariableHeader::CloseTopicCreatesResp { .. } => Ok(()),
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected CloseTopicCreatesResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
        }
    }

    pub(crate) async fn describe_stream_by_name_classified(
        &self,
        name: &str,
        count: u32,
        timeout: Duration,
    ) -> Result<(StreamId, Vec<ExtentInfo>), SmRpcError> {
        let req = Frame::new(
            VariableHeader::DescribeStream {
                request_id: self.alloc_request_id(),
                stream_id: StreamId(0),
                count,
                stream_name: Some(Bytes::from(name.to_owned())),
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        let (stream_id, extents) = match resp.variable_header {
            VariableHeader::DescribeStreamResp {
                stream_id, extents, ..
            } => (stream_id, extents),
            other => {
                return Err(SmRpcError::ServerOrProtocol(
                    InvalidFrameSnafu {
                        message: format!("expected DescribeStreamResp, got {:?}", other.opcode()),
                    }
                    .build(),
                ));
            }
        };
        self.cache_primary_from_extents(stream_id, &extents).await;
        Ok((stream_id, extents))
    }

    /// Wait up to `timeout` for `stream_id` to publish a ready primary route.
    ///
    /// Polls `describe_stream(stream_id, 1, remaining)` with capped backoff (`2ms -> 50ms`)
    /// while StreamManager reports an existing `Pending` stream (`Ok([])`), and
    /// fails immediately on `UnknownStream` or other server errors.
    pub async fn wait_stream_ready(
        &self,
        stream_id: StreamId,
        timeout: Duration,
    ) -> Result<(ExtentId, Epoch, String), StorageError> {
        let timeout_err = || {
            common::errors::StreamReadyTimeoutSnafu {
                stream_id,
                timeout_ms: timeout.as_millis(),
            }
            .build()
        };
        let deadline = std::time::Instant::now() + timeout;
        let mut delay = Duration::from_millis(2);
        loop {
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(timeout_err());
            }
            let remaining = deadline - now;
            let extents = match self.describe_stream(stream_id, 1, remaining).await {
                Ok(e) => e,
                Err(StorageError::Network { .. }) if std::time::Instant::now() >= deadline => {
                    return Err(timeout_err());
                }
                Err(e) => return Err(e),
            };
            // Write readiness requires an active `Mutable` extent with a live Primary
            // (never falling back to an `Immutable` predecessor while a successor is Pending).
            if let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable)
                && let Some(primary) = target
                    .replicas
                    .iter()
                    .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
            {
                self.cache_primary(stream_id, &primary.node_addr).await;
                return Ok((
                    ExtentId(target.extent_id),
                    target.epoch,
                    primary.node_addr.clone(),
                ));
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(timeout_err());
            }
            let sleep_for = delay.min(deadline - now);
            tokio::time::sleep(sleep_for).await;
            delay = (delay * 2).min(Duration::from_millis(50));
        }
    }

    /// Open a stream by name: describe if it exists, create if absent, and wait
    /// until its initial Primary route is ready and cached.
    ///
    /// The creation path exposes the same per-stream settings as `create_stream`.
    /// Returns the `StreamId`. The primary address is cached internally and
    /// can be retrieved via `cached_primary`.
    pub async fn open(
        &self,
        stream_name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        match self.describe_stream_by_name(stream_name, 1).await {
            Ok((stream_id, extents)) => {
                if extents.is_empty() {
                    let _ = self
                        .wait_stream_ready(stream_id, self.request_timeout)
                        .await?;
                } else if self.cached_primary(stream_id).await.is_none() {
                    self.describe_stream(stream_id, 0, self.request_timeout)
                        .await?;
                }
                Ok(stream_id)
            }
            Err(StorageError::UnknownStream { .. }) => {
                let stream_id = match self
                    .create_stream(
                        stream_name,
                        replication_factor,
                        storage_class,
                        common::types::TimestampType::LogAppendTime,
                        policy,
                    )
                    .await
                {
                    Ok(sid) => sid,
                    Err(StorageError::StreamAlreadyExists { .. }) => {
                        let (sid, extents) = self.describe_stream_by_name(stream_name, 1).await?;
                        if !extents.is_empty() && self.cached_primary(sid).await.is_some() {
                            return Ok(sid);
                        }
                        sid
                    }
                    Err(e) => return Err(e),
                };
                let _ = self
                    .wait_stream_ready(stream_id, self.request_timeout)
                    .await?;
                Ok(stream_id)
            }
            Err(e) => Err(e),
        }
    }

    /// Get the cached primary ExtentNode address for a stream.
    pub async fn cached_primary(&self, stream_id: StreamId) -> Option<String> {
        self.primary_cache.lock().await.get(&stream_id).cloned()
    }

    /// Update the primary address cache for a stream.
    pub(super) async fn cache_primary(&self, stream_id: StreamId, addr: &str) {
        self.primary_cache
            .lock()
            .await
            .insert(stream_id, addr.to_string());
    }

    /// Extract and cache the primary address from extent info.
    ///
    /// Prefers the active extent's primary; falls back to any extent's primary
    /// since all extents within an epoch share the same replica set.
    async fn cache_primary_from_extents(&self, stream_id: StreamId, extents: &[ExtentInfo]) {
        let target = extents
            .iter()
            .find(|e| e.state == ExtentState::Mutable)
            .or_else(|| extents.first());
        if let Some(ext) = target
            && let Some(primary) = ext.replicas.iter().find(|r| r.role == 0)
        {
            self.cache_primary(stream_id, &primary.node_addr).await;
        }
    }
}
