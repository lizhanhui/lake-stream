use common::errors::StorageError;
use common::types::RepairOutcome;
use flatbuffers::FlatBufferBuilder;

use super::helpers::{
    EncodedMessage, build_fb_epoch_transitions, build_fb_extent_infos, build_fb_node_detail,
    build_fb_node_details, checked_str, to_fb_error_code, to_fb_heal_replica_action,
    to_fb_isolate_mode, to_fb_storage_class,
};
use crate::fb::lake_stream::rpc as fb;
use crate::frame::VariableHeader;

pub(super) fn encode<'a>(
    vh: &VariableHeader,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Result<EncodedMessage, StorageError> {
    let res = match vh {
        VariableHeader::DescribeStream {
            request_id,
            stream_id,
            count,
            stream_name,
        } => {
            let name_off = match stream_name {
                Some(name) => Some(fbb.create_string(checked_str("stream_name", name)?)),
                None => None,
            };
            (
                fb::Message::DescribeStream,
                fb::DescribeStream::create(
                    fbb,
                    &fb::DescribeStreamArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        count: *count,
                        stream_name: name_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DescribeStreamResp {
            request_id,
            stream_id,
            extents,
        } => {
            let extents_off = build_fb_extent_infos(fbb, extents);
            (
                fb::Message::DescribeStreamResp,
                fb::DescribeStreamResp::create(
                    fbb,
                    &fb::DescribeStreamRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extents: extents_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DescribeStreamRespError {
            request_id,
            stream_id,
            error_code,
        } => (
            fb::Message::DescribeStreamRespError,
            fb::DescribeStreamRespError::create(
                fbb,
                &fb::DescribeStreamRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DescribeExtent {
            request_id,
            stream_id,
            extent_id,
        } => (
            fb::Message::DescribeExtent,
            fb::DescribeExtent::create(
                fbb,
                &fb::DescribeExtentArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    extent_id: extent_id.0,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DescribeExtentResp {
            request_id,
            stream_id,
            extents,
        } => {
            let extents_off = build_fb_extent_infos(fbb, extents);
            (
                fb::Message::DescribeExtentResp,
                fb::DescribeExtentResp::create(
                    fbb,
                    &fb::DescribeExtentRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extents: extents_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DescribeExtentRespError {
            request_id,
            stream_id,
            extent_id,
            error_code,
        } => (
            fb::Message::DescribeExtentRespError,
            fb::DescribeExtentRespError::create(
                fbb,
                &fb::DescribeExtentRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    extent_id: extent_id.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::Seek {
            request_id,
            stream_id,
            offset,
        } => (
            fb::Message::Seek,
            fb::Seek::create(
                fbb,
                &fb::SeekArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    offset: offset.0,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::SeekResp {
            request_id,
            stream_id,
            offset,
            extents,
        } => {
            let extents_off = build_fb_extent_infos(fbb, extents);
            (
                fb::Message::SeekResp,
                fb::SeekResp::create(
                    fbb,
                    &fb::SeekRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        offset: offset.0,
                        extents: extents_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::SeekRespError {
            request_id,
            stream_id,
            offset,
            error_code,
        } => (
            fb::Message::SeekRespError,
            fb::SeekRespError::create(
                fbb,
                &fb::SeekRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    offset: offset.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::SeekTimestamp {
            request_id,
            stream_id,
            timestamp_ms,
        } => (
            fb::Message::SeekTimestamp,
            fb::SeekTimestamp::create(
                fbb,
                &fb::SeekTimestampArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    timestamp_ms: *timestamp_ms,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::SeekTimestampResp {
            request_id,
            stream_id,
            timestamp_ms,
            trim_offset,
            exact_match,
            extents,
        } => {
            let extents_off = build_fb_extent_infos(fbb, extents);
            let (has_exact, exact_offset, has_exact_timestamp, exact_timestamp_ms) =
                match exact_match {
                    Some((off, Some(ts))) => (true, off.0, true, *ts),
                    Some((off, None)) => (true, off.0, false, 0),
                    None => (false, 0, false, 0),
                };
            (
                fb::Message::SeekTimestampResp,
                fb::SeekTimestampResp::create(
                    fbb,
                    &fb::SeekTimestampRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        timestamp_ms: *timestamp_ms,
                        trim_offset: *trim_offset,
                        has_exact,
                        exact_offset,
                        has_exact_timestamp,
                        exact_timestamp_ms,
                        extents: extents_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::SeekTimestampRespError {
            request_id,
            stream_id,
            timestamp_ms,
            error_code,
        } => (
            fb::Message::SeekTimestampRespError,
            fb::SeekTimestampRespError::create(
                fbb,
                &fb::SeekTimestampRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    timestamp_ms: *timestamp_ms,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DescribeNode { request_id, target } => {
            let target_off = target.as_deref().map(|t| fbb.create_string(t));
            (
                fb::Message::DescribeNode,
                fb::DescribeNode::create(
                    fbb,
                    &fb::DescribeNodeArgs {
                        request_id: *request_id,
                        target: target_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DescribeNodeResp { request_id, nodes } => {
            let nodes_off = build_fb_node_details(fbb, nodes);
            (
                fb::Message::DescribeNodeResp,
                fb::DescribeNodeResp::create(
                    fbb,
                    &fb::DescribeNodeRespArgs {
                        request_id: *request_id,
                        nodes: nodes_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DescribeNodeRespError {
            request_id,
            error_code,
        } => (
            fb::Message::DescribeNodeRespError,
            fb::DescribeNodeRespError::create(
                fbb,
                &fb::DescribeNodeRespErrorArgs {
                    request_id: *request_id,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DescribeTransitions {
            request_id,
            stream_id,
            limit,
        } => (
            fb::Message::DescribeTransitions,
            fb::DescribeTransitions::create(
                fbb,
                &fb::DescribeTransitionsArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    limit: *limit,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DescribeTransitionsResp {
            request_id,
            stream_id,
            transitions,
        } => {
            let transitions_off = build_fb_epoch_transitions(fbb, transitions);
            (
                fb::Message::DescribeTransitionsResp,
                fb::DescribeTransitionsResp::create(
                    fbb,
                    &fb::DescribeTransitionsRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        transitions: transitions_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DescribeTransitionsRespError {
            request_id,
            stream_id,
            error_code,
        } => (
            fb::Message::DescribeTransitionsRespError,
            fb::DescribeTransitionsRespError::create(
                fbb,
                &fb::DescribeTransitionsRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::RepairStream {
            request_id,
            stream_id,
            stream_name,
            all_stuck,
            dry_run,
            accept_data_loss,
        } => {
            let name_off = stream_name.as_deref().map(|s| fbb.create_string(s));
            (
                fb::Message::RepairStream,
                fb::RepairStream::create(
                    fbb,
                    &fb::RepairStreamArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        stream_name: name_off,
                        all_stuck: *all_stuck,
                        dry_run: *dry_run,
                        accept_data_loss: *accept_data_loss,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::RepairStreamResp {
            request_id,
            results,
        } => {
            let mut item_offs = Vec::with_capacity(results.len());
            for item in results {
                let name_off = fbb.create_string(&item.stream_name);
                let addr_off = fbb.create_string(&item.new_primary_addr);
                let detail_off = fbb.create_string(&item.detail);
                let outcome = match item.outcome {
                    RepairOutcome::RepairedZeroLoss => fb::RepairOutcome::RepairedZeroLoss,
                    RepairOutcome::RepairedFromSurvivor => fb::RepairOutcome::RepairedFromSurvivor,
                    RepairOutcome::RepairedFromMetadataFloor => {
                        fb::RepairOutcome::RepairedFromMetadataFloor
                    }
                    RepairOutcome::WouldRepairZeroLoss => fb::RepairOutcome::WouldRepairZeroLoss,
                    RepairOutcome::WouldRepairDataLoss => fb::RepairOutcome::WouldRepairDataLoss,
                    RepairOutcome::HealthySkipped => fb::RepairOutcome::HealthySkipped,
                    RepairOutcome::Failed => fb::RepairOutcome::Failed,
                };
                item_offs.push(fb::RepairStreamItem::create(
                    fbb,
                    &fb::RepairStreamItemArgs {
                        stream_id: item.stream_id,
                        stream_name: Some(name_off),
                        storage_class: to_fb_storage_class(item.storage_class),
                        old_epoch: item.old_epoch,
                        new_epoch: item.new_epoch,
                        sealed_end_offset: item.sealed_end_offset,
                        new_primary_addr: Some(addr_off),
                        outcome,
                        data_loss: item.data_loss,
                        detail: Some(detail_off),
                    },
                ));
            }
            let results_off = fbb.create_vector(&item_offs);
            (
                fb::Message::RepairStreamResp,
                fb::RepairStreamResp::create(
                    fbb,
                    &fb::RepairStreamRespArgs {
                        request_id: *request_id,
                        results: Some(results_off),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::RepairStreamRespError {
            request_id,
            error_code,
        } => (
            fb::Message::RepairStreamRespError,
            fb::RepairStreamRespError::create(
                fbb,
                &fb::RepairStreamRespErrorArgs {
                    request_id: *request_id,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::FenceWalWriterRequest {
            request_id,
            stream_id,
            writer_token,
            expected_min_committed_end,
        } => (
            fb::Message::FenceWalWriterRequest,
            fb::FenceWalWriterRequest::create(
                fbb,
                &fb::FenceWalWriterRequestArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    writer_token: *writer_token,
                    expected_min_committed_end: *expected_min_committed_end,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::FenceWalWriterResp {
            request_id,
            stream_id,
            previous_epoch,
            sealed_epoch,
            committed_end,
            writer_token,
            primary_addr,
        } => {
            let addr_off = fbb.create_string(primary_addr);
            (
                fb::Message::FenceWalWriterResp,
                fb::FenceWalWriterResp::create(
                    fbb,
                    &fb::FenceWalWriterRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        previous_epoch: previous_epoch.0,
                        sealed_epoch: sealed_epoch.0,
                        committed_end: *committed_end,
                        writer_token: *writer_token,
                        primary_addr: Some(addr_off),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::FenceWalWriterRespError {
            request_id,
            stream_id,
            error_code,
        } => (
            fb::Message::FenceWalWriterRespError,
            fb::FenceWalWriterRespError::create(
                fbb,
                &fb::FenceWalWriterRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::CloseTopicCreatesRequest {
            request_id,
            namespace_id,
            provision_seq,
        } => {
            let ns = fbb.create_vector(namespace_id);
            (
                fb::Message::CloseTopicCreatesRequest,
                fb::CloseTopicCreatesRequest::create(
                    fbb,
                    &fb::CloseTopicCreatesRequestArgs {
                        request_id: *request_id,
                        namespace_id: Some(ns),
                        provision_seq: *provision_seq,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::CloseTopicCreatesResp { request_id } => (
            fb::Message::CloseTopicCreatesResp,
            fb::CloseTopicCreatesResp::create(
                fbb,
                &fb::CloseTopicCreatesRespArgs {
                    request_id: *request_id,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::CloseTopicCreatesRespError {
            request_id,
            error_code,
        } => (
            fb::Message::CloseTopicCreatesRespError,
            fb::CloseTopicCreatesRespError::create(
                fbb,
                &fb::CloseTopicCreatesRespErrorArgs {
                    request_id: *request_id,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::IsolateNode {
            request_id,
            target,
            mode,
        } => {
            let target_off = fbb.create_string(target);
            (
                fb::Message::IsolateNode,
                fb::IsolateNode::create(
                    fbb,
                    &fb::IsolateNodeArgs {
                        request_id: *request_id,
                        target: Some(target_off),
                        mode: to_fb_isolate_mode(*mode),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::IsolateNodeResp { request_id, node } => {
            let node_off = build_fb_node_detail(fbb, node);
            (
                fb::Message::IsolateNodeResp,
                fb::IsolateNodeResp::create(
                    fbb,
                    &fb::IsolateNodeRespArgs {
                        request_id: *request_id,
                        node: Some(node_off),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::IsolateNodeRespError {
            request_id,
            error_code,
        } => (
            fb::Message::IsolateNodeRespError,
            fb::IsolateNodeRespError::create(
                fbb,
                &fb::IsolateNodeRespErrorArgs {
                    request_id: *request_id,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::UnisolateNode { request_id, target } => {
            let target_off = fbb.create_string(target);
            (
                fb::Message::UnisolateNode,
                fb::UnisolateNode::create(
                    fbb,
                    &fb::UnisolateNodeArgs {
                        request_id: *request_id,
                        target: Some(target_off),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::UnisolateNodeResp { request_id, node } => {
            let node_off = build_fb_node_detail(fbb, node);
            (
                fb::Message::UnisolateNodeResp,
                fb::UnisolateNodeResp::create(
                    fbb,
                    &fb::UnisolateNodeRespArgs {
                        request_id: *request_id,
                        node: Some(node_off),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::UnisolateNodeRespError {
            request_id,
            error_code,
        } => (
            fb::Message::UnisolateNodeRespError,
            fb::UnisolateNodeRespError::create(
                fbb,
                &fb::UnisolateNodeRespErrorArgs {
                    request_id: *request_id,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::HealReplica {
            request_id,
            stream_id,
            epoch,
            stalled_addrs,
        } => {
            let addr_offs: Vec<_> = stalled_addrs.iter().map(|a| fbb.create_string(a)).collect();
            let addrs_vec = fbb.create_vector(&addr_offs);
            (
                fb::Message::HealReplica,
                fb::HealReplica::create(
                    fbb,
                    &fb::HealReplicaArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        stalled_addrs: Some(addrs_vec),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::HealReplicaResp {
            request_id,
            stream_id,
            new_epoch,
            action,
        } => (
            fb::Message::HealReplicaResp,
            fb::HealReplicaResp::create(
                fbb,
                &fb::HealReplicaRespArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    new_epoch: new_epoch.0,
                    action: to_fb_heal_replica_action(*action),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::HealReplicaRespError {
            request_id,
            stream_id,
            error_code,
        } => (
            fb::Message::HealReplicaRespError,
            fb::HealReplicaRespError::create(
                fbb,
                &fb::HealReplicaRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DeleteStream {
            request_id,
            stream_id,
            s3_keys,
        } => {
            let s3_keys_off = if s3_keys.is_empty() {
                None
            } else {
                let offs: Vec<_> = s3_keys.iter().map(|k| fbb.create_string(k)).collect();
                Some(fbb.create_vector(&offs))
            };
            (
                fb::Message::DeleteStream,
                fb::DeleteStream::create(
                    fbb,
                    &fb::DeleteStreamArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        s3_keys: s3_keys_off,
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::DeleteStreamResp {
            request_id,
            stream_id,
        } => (
            fb::Message::DeleteStreamResp,
            fb::DeleteStreamResp::create(
                fbb,
                &fb::DeleteStreamRespArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                },
            )
            .as_union_value(),
        ),
        VariableHeader::DeleteStreamRespError {
            request_id,
            stream_id,
            error_code,
        } => (
            fb::Message::DeleteStreamRespError,
            fb::DeleteStreamRespError::create(
                fbb,
                &fb::DeleteStreamRespErrorArgs {
                    request_id: *request_id,
                    stream_id: stream_id.0,
                    error_code: to_fb_error_code(*error_code),
                },
            )
            .as_union_value(),
        ),
        _ => unreachable!("non-discovery/admin header routed to discovery_and_admin::encode"),
    };
    Ok(res)
}
