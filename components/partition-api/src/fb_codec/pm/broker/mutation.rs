//! FlatBuffers encoder/decoder for `BrokerMutation`.

use flatbuffers::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};

use super::primitives::*;
use crate::broker::BrokerMutation;
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_uuid, encode_uuid};
use crate::{Result, invalid};

pub(super) fn encode_mutation<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    op: &BrokerMutation,
) -> (fb::BrokerMutationBody, WIPOffset<UnionWIPOffset>) {
    match op {
        BrokerMutation::Register {
            requested_id,
            observed_peer,
            incarnation_id,
            advertisement,
        } => {
            let observed_peer = observed_peer.map(|p| encode_peer(fbb, p));
            let advertisement = encode_advertisement(fbb, advertisement);
            let t = fb::MRegister::create(
                fbb,
                &fb::MRegisterArgs {
                    has_requested_id: requested_id.is_some(),
                    requested_id: requested_id.unwrap_or(0),
                    observed_peer,
                    incarnation_id: *incarnation_id,
                    advertisement: Some(advertisement),
                },
            );
            (fb::BrokerMutationBody::MRegister, t.as_union_value())
        }
        BrokerMutation::Renew { seq } => {
            let t = fb::MRenew::create(fbb, &fb::MRenewArgs { seq: *seq });
            (fb::BrokerMutationBody::MRenew, t.as_union_value())
        }
        BrokerMutation::Stop => {
            let t = fb::MStop::create(fbb, &fb::MStopArgs {});
            (fb::BrokerMutationBody::MStop, t.as_union_value())
        }
        BrokerMutation::ConfirmExpired { target } => {
            let target = encode_peer(fbb, *target);
            let t = fb::MConfirmExpired::create(
                fbb,
                &fb::MConfirmExpiredArgs {
                    target: Some(target),
                },
            );
            (fb::BrokerMutationBody::MConfirmExpired, t.as_union_value())
        }
        BrokerMutation::CollectDeaths { candidates } => {
            let offsets: Vec<_> = candidates
                .iter()
                .map(|c| encode_death_candidate(fbb, *c))
                .collect();
            let candidates = fbb.create_vector(&offsets);
            let t = fb::MCollectDeaths::create(
                fbb,
                &fb::MCollectDeathsArgs {
                    candidates: Some(candidates),
                },
            );
            (fb::BrokerMutationBody::MCollectDeaths, t.as_union_value())
        }
        BrokerMutation::BeginTopic {
            op_id,
            topic_id,
            spec,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let spec = encode_topic_spec(fbb, spec);
            let t = fb::MBeginTopic::create(
                fbb,
                &fb::MBeginTopicArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    spec: Some(spec),
                },
            );
            (fb::BrokerMutationBody::MBeginTopic, t.as_union_value())
        }
        BrokerMutation::RecordPartition {
            op_id,
            topic_id,
            partition_idx,
            stream_id,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MRecordPartition::create(
                fbb,
                &fb::MRecordPartitionArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    partition_idx: *partition_idx,
                    stream_id: *stream_id,
                },
            );
            (fb::BrokerMutationBody::MRecordPartition, t.as_union_value())
        }
        BrokerMutation::PublishTopic {
            op_id,
            topic_id,
            bindings_gen,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MPublishTopic::create(
                fbb,
                &fb::MPublishTopicArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    bindings_gen: *bindings_gen,
                },
            );
            (fb::BrokerMutationBody::MPublishTopic, t.as_union_value())
        }
        BrokerMutation::ChangeBindings {
            topic_id,
            expected_bindings_version,
            change,
        } => {
            let topic_id = encode_uuid(fbb, topic_id);
            let change = encode_binding_change(fbb, change);
            let t = fb::MChangeBindings::create(
                fbb,
                &fb::MChangeBindingsArgs {
                    topic_id: Some(topic_id),
                    expected_bindings_version: *expected_bindings_version,
                    change: Some(change),
                },
            );
            (fb::BrokerMutationBody::MChangeBindings, t.as_union_value())
        }
        BrokerMutation::SetPartitionStrategy {
            topic_id,
            expected_topic_version,
            strategy,
        } => {
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MSetPartitionStrategy::create(
                fbb,
                &fb::MSetPartitionStrategyArgs {
                    topic_id: Some(topic_id),
                    expected_topic_version: *expected_topic_version,
                    strategy: *strategy,
                },
            );
            (
                fb::BrokerMutationBody::MSetPartitionStrategy,
                t.as_union_value(),
            )
        }
        BrokerMutation::AbortTopic {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MAbortTopic::create(
                fbb,
                &fb::MAbortTopicArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    expected_topic_version: *expected_topic_version,
                },
            );
            (fb::BrokerMutationBody::MAbortTopic, t.as_union_value())
        }
        BrokerMutation::BeginDelete {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MBeginDelete::create(
                fbb,
                &fb::MBeginDeleteArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    expected_topic_version: *expected_topic_version,
                },
            );
            (fb::BrokerMutationBody::MBeginDelete, t.as_union_value())
        }
        BrokerMutation::RecordCreatesClosed {
            op_id,
            topic_id,
            token,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let token = encode_token(fbb, *token);
            let t = fb::MRecordCreatesClosed::create(
                fbb,
                &fb::MRecordCreatesClosedArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    token: Some(token),
                },
            );
            (
                fb::BrokerMutationBody::MRecordCreatesClosed,
                t.as_union_value(),
            )
        }
        BrokerMutation::RecordStreamRemoved {
            op_id,
            topic_id,
            partition_idx,
            stream_id,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MRecordStreamRemoved::create(
                fbb,
                &fb::MRecordStreamRemovedArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    partition_idx: *partition_idx,
                    has_stream_id: stream_id.is_some(),
                    stream_id: stream_id.unwrap_or(0),
                },
            );
            (
                fb::BrokerMutationBody::MRecordStreamRemoved,
                t.as_union_value(),
            )
        }
        BrokerMutation::PurgeTopicPage {
            op_id,
            topic_id,
            cursor,
        } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::MPurgeTopicPage::create(
                fbb,
                &fb::MPurgeTopicPageArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                    cursor,
                },
            );
            (fb::BrokerMutationBody::MPurgeTopicPage, t.as_union_value())
        }
        BrokerMutation::FinishDelete { op_id, topic_id } => {
            let op_id = encode_uuid(fbb, op_id);
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::MFinishDelete::create(
                fbb,
                &fb::MFinishDeleteArgs {
                    op_id: Some(op_id),
                    topic_id: Some(topic_id),
                },
            );
            (fb::BrokerMutationBody::MFinishDelete, t.as_union_value())
        }
        BrokerMutation::StepAtg {
            parent_node_id,
            namespace,
            depth,
            segment,
        } => {
            let segment = fbb.create_string(segment);
            let t = fb::MStepAtg::create(
                fbb,
                &fb::MStepAtgArgs {
                    parent_node_id: *parent_node_id,
                    namespace_root: encode_atg_ns(*namespace),
                    depth: *depth,
                    segment: Some(segment),
                },
            );
            (fb::BrokerMutationBody::MStepAtg, t.as_union_value())
        }
        BrokerMutation::BeginAtgStream {
            parent_node_id,
            route_hash,
            route_pattern,
            spec,
        } => {
            let route_pattern = fbb.create_string(route_pattern);
            let spec = encode_atg_spec(fbb, *spec);
            let t = fb::MBeginAtgStream::create(
                fbb,
                &fb::MBeginAtgStreamArgs {
                    parent_node_id: *parent_node_id,
                    route_hash: *route_hash,
                    route_pattern: Some(route_pattern),
                    spec: Some(spec),
                },
            );
            (fb::BrokerMutationBody::MBeginAtgStream, t.as_union_value())
        }
        BrokerMutation::PublishAtgStream {
            parent_node_id,
            route_hash,
            stream_id,
        } => {
            let t = fb::MPublishAtgStream::create(
                fbb,
                &fb::MPublishAtgStreamArgs {
                    parent_node_id: *parent_node_id,
                    route_hash: *route_hash,
                    stream_id: *stream_id,
                },
            );
            (
                fb::BrokerMutationBody::MPublishAtgStream,
                t.as_union_value(),
            )
        }
        BrokerMutation::AcquireGroup {
            group_id,
            kafka_epoch,
            expected_claim_epoch,
        } => {
            let group_id = fbb.create_string(group_id);
            let t = fb::MAcquireGroup::create(
                fbb,
                &fb::MAcquireGroupArgs {
                    group_id: Some(group_id),
                    kafka_epoch: *kafka_epoch,
                    has_expected_claim_epoch: expected_claim_epoch.is_some(),
                    expected_claim_epoch: expected_claim_epoch.unwrap_or(0),
                },
            );
            (fb::BrokerMutationBody::MAcquireGroup, t.as_union_value())
        }
        BrokerMutation::BeginGroupUpload {
            token,
            base_version,
            persist_seq,
            upload_id,
        } => {
            let token = encode_coord_token(fbb, token);
            let upload_id = encode_uuid(fbb, upload_id);
            let t = fb::MBeginGroupUpload::create(
                fbb,
                &fb::MBeginGroupUploadArgs {
                    token: Some(token),
                    base_version: *base_version,
                    persist_seq: *persist_seq,
                    upload_id: Some(upload_id),
                },
            );
            (
                fb::BrokerMutationBody::MBeginGroupUpload,
                t.as_union_value(),
            )
        }
        BrokerMutation::AbortGroupUpload { token, upload_id } => {
            let token = encode_coord_token(fbb, token);
            let upload_id = encode_uuid(fbb, upload_id);
            let t = fb::MAbortGroupUpload::create(
                fbb,
                &fb::MAbortGroupUploadArgs {
                    token: Some(token),
                    upload_id: Some(upload_id),
                },
            );
            (
                fb::BrokerMutationBody::MAbortGroupUpload,
                t.as_union_value(),
            )
        }
        BrokerMutation::PutGroupSnapshot {
            token,
            base_version,
            persist_seq,
            state_version,
            header,
            members,
        } => {
            let token = encode_coord_token(fbb, token);
            let header = encode_group_header(fbb, header);
            let member_offsets: Vec<_> = members
                .iter()
                .map(|m| encode_group_member(fbb, m))
                .collect();
            let members = fbb.create_vector(&member_offsets);
            let t = fb::MPutGroupSnapshot::create(
                fbb,
                &fb::MPutGroupSnapshotArgs {
                    token: Some(token),
                    base_version: *base_version,
                    persist_seq: *persist_seq,
                    state_version: *state_version,
                    header: Some(header),
                    members: Some(members),
                },
            );
            (
                fb::BrokerMutationBody::MPutGroupSnapshot,
                t.as_union_value(),
            )
        }
        BrokerMutation::AckGroupUploadRetired { upload_id } => {
            let upload_id = encode_uuid(fbb, upload_id);
            let t = fb::MAckGroupUploadRetired::create(
                fbb,
                &fb::MAckGroupUploadRetiredArgs {
                    upload_id: Some(upload_id),
                },
            );
            (
                fb::BrokerMutationBody::MAckGroupUploadRetired,
                t.as_union_value(),
            )
        }
        BrokerMutation::CommitOffsets {
            token,
            group_version,
            expected_offset_revision,
            generation_id,
            member_id,
            group_instance_id,
            entries,
        } => {
            let token = encode_coord_token(fbb, token);
            let member_id = fbb.create_string(member_id);
            let group_instance_id = group_instance_id.as_deref().map(|s| fbb.create_string(s));
            let entry_offsets: Vec<_> = entries
                .iter()
                .map(|e| encode_offset_commit_item(fbb, e))
                .collect();
            let entries = fbb.create_vector(&entry_offsets);
            let t = fb::MCommitOffsets::create(
                fbb,
                &fb::MCommitOffsetsArgs {
                    token: Some(token),
                    group_version: *group_version,
                    expected_offset_revision: *expected_offset_revision,
                    generation_id: *generation_id,
                    member_id: Some(member_id),
                    group_instance_id,
                    entries: Some(entries),
                },
            );
            (fb::BrokerMutationBody::MCommitOffsets, t.as_union_value())
        }
        BrokerMutation::ReserveProducerBlock => {
            let t = fb::MReserveProducerBlock::create(fbb, &fb::MReserveProducerBlockArgs {});
            (
                fb::BrokerMutationBody::MReserveProducerBlock,
                t.as_union_value(),
            )
        }
        BrokerMutation::RecordRoutesCleared { target, died_at_ms } => {
            let target = encode_peer(fbb, *target);
            let t = fb::MRecordRoutesCleared::create(
                fbb,
                &fb::MRecordRoutesClearedArgs {
                    target: Some(target),
                    died_at_ms: *died_at_ms,
                },
            );
            (
                fb::BrokerMutationBody::MRecordRoutesCleared,
                t.as_union_value(),
            )
        }
        BrokerMutation::BeginVersion(req) => {
            let req = encode_begin_version(fbb, req);
            let t = fb::MBeginVersion::create(fbb, &fb::MBeginVersionArgs { req: Some(req) });
            (fb::BrokerMutationBody::MBeginVersion, t.as_union_value())
        }
        BrokerMutation::PutPart(req) => {
            let req = encode_put_part(fbb, req);
            let t = fb::MPutPart::create(fbb, &fb::MPutPartArgs { req: Some(req) });
            (fb::BrokerMutationBody::MPutPart, t.as_union_value())
        }
        BrokerMutation::CommitVersion(req) => {
            let req = encode_commit_version(fbb, req);
            let t = fb::MCommitVersion::create(fbb, &fb::MCommitVersionArgs { req: Some(req) });
            (fb::BrokerMutationBody::MCommitVersion, t.as_union_value())
        }
        BrokerMutation::AbortVersion(req) => {
            let req = encode_abort_version(fbb, req);
            let t = fb::MAbortVersion::create(fbb, &fb::MAbortVersionArgs { req: Some(req) });
            (fb::BrokerMutationBody::MAbortVersion, t.as_union_value())
        }
    }
}

pub(super) fn decode_mutation(m: fb::BrokerCallMutate<'_>) -> Result<BrokerMutation> {
    match m.op_type() {
        fb::BrokerMutationBody::MRegister => {
            let r = m
                .op_as_mregister()
                .ok_or_else(|| invalid("missing MRegister"))?;
            Ok(BrokerMutation::Register {
                requested_id: r.has_requested_id().then(|| r.requested_id()),
                observed_peer: r.observed_peer().map(decode_peer),
                incarnation_id: r.incarnation_id(),
                advertisement: decode_advertisement(
                    r.advertisement()
                        .ok_or_else(|| invalid("missing MRegister.advertisement"))?,
                )?,
            })
        }
        fb::BrokerMutationBody::MRenew => {
            let r = m.op_as_mrenew().ok_or_else(|| invalid("missing MRenew"))?;
            Ok(BrokerMutation::Renew { seq: r.seq() })
        }
        fb::BrokerMutationBody::MStop => Ok(BrokerMutation::Stop),
        fb::BrokerMutationBody::MConfirmExpired => {
            let r = m
                .op_as_mconfirm_expired()
                .ok_or_else(|| invalid("missing MConfirmExpired"))?;
            Ok(BrokerMutation::ConfirmExpired {
                target: decode_peer(
                    r.target()
                        .ok_or_else(|| invalid("missing MConfirmExpired.target"))?,
                ),
            })
        }
        fb::BrokerMutationBody::MCollectDeaths => {
            let r = m
                .op_as_mcollect_deaths()
                .ok_or_else(|| invalid("missing MCollectDeaths"))?;
            let candidates = r
                .candidates()
                .map(|v| v.iter().map(decode_death_candidate).collect())
                .unwrap_or_default();
            Ok(BrokerMutation::CollectDeaths { candidates })
        }
        fb::BrokerMutationBody::MBeginTopic => {
            let r = m
                .op_as_mbegin_topic()
                .ok_or_else(|| invalid("missing MBeginTopic"))?;
            Ok(BrokerMutation::BeginTopic {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                spec: decode_topic_spec(
                    r.spec()
                        .ok_or_else(|| invalid("missing MBeginTopic.spec"))?,
                )?,
            })
        }
        fb::BrokerMutationBody::MRecordPartition => {
            let r = m
                .op_as_mrecord_partition()
                .ok_or_else(|| invalid("missing MRecordPartition"))?;
            Ok(BrokerMutation::RecordPartition {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                partition_idx: r.partition_idx(),
                stream_id: r.stream_id(),
            })
        }
        fb::BrokerMutationBody::MPublishTopic => {
            let r = m
                .op_as_mpublish_topic()
                .ok_or_else(|| invalid("missing MPublishTopic"))?;
            Ok(BrokerMutation::PublishTopic {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                bindings_gen: r.bindings_gen(),
            })
        }
        fb::BrokerMutationBody::MChangeBindings => {
            let r = m
                .op_as_mchange_bindings()
                .ok_or_else(|| invalid("missing MChangeBindings"))?;
            Ok(BrokerMutation::ChangeBindings {
                topic_id: decode_uuid(r.topic_id())?,
                expected_bindings_version: r.expected_bindings_version(),
                change: decode_binding_change(
                    r.change()
                        .ok_or_else(|| invalid("missing MChangeBindings.change"))?,
                )?,
            })
        }
        fb::BrokerMutationBody::MSetPartitionStrategy => {
            let r = m
                .op_as_mset_partition_strategy()
                .ok_or_else(|| invalid("missing MSetPartitionStrategy"))?;
            Ok(BrokerMutation::SetPartitionStrategy {
                topic_id: decode_uuid(r.topic_id())?,
                expected_topic_version: r.expected_topic_version(),
                strategy: r.strategy(),
            })
        }
        fb::BrokerMutationBody::MAbortTopic => {
            let r = m
                .op_as_mabort_topic()
                .ok_or_else(|| invalid("missing MAbortTopic"))?;
            Ok(BrokerMutation::AbortTopic {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                expected_topic_version: r.expected_topic_version(),
            })
        }
        fb::BrokerMutationBody::MBeginDelete => {
            let r = m
                .op_as_mbegin_delete()
                .ok_or_else(|| invalid("missing MBeginDelete"))?;
            Ok(BrokerMutation::BeginDelete {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                expected_topic_version: r.expected_topic_version(),
            })
        }
        fb::BrokerMutationBody::MRecordCreatesClosed => {
            let r = m
                .op_as_mrecord_creates_closed()
                .ok_or_else(|| invalid("missing MRecordCreatesClosed"))?;
            Ok(BrokerMutation::RecordCreatesClosed {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                token: decode_token(
                    r.token()
                        .ok_or_else(|| invalid("missing MRecordCreatesClosed.token"))?,
                )?,
            })
        }
        fb::BrokerMutationBody::MRecordStreamRemoved => {
            let r = m
                .op_as_mrecord_stream_removed()
                .ok_or_else(|| invalid("missing MRecordStreamRemoved"))?;
            Ok(BrokerMutation::RecordStreamRemoved {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                partition_idx: r.partition_idx(),
                stream_id: r.has_stream_id().then(|| r.stream_id()),
            })
        }
        fb::BrokerMutationBody::MPurgeTopicPage => {
            let r = m
                .op_as_mpurge_topic_page()
                .ok_or_else(|| invalid("missing MPurgeTopicPage"))?;
            Ok(BrokerMutation::PurgeTopicPage {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerMutationBody::MFinishDelete => {
            let r = m
                .op_as_mfinish_delete()
                .ok_or_else(|| invalid("missing MFinishDelete"))?;
            Ok(BrokerMutation::FinishDelete {
                op_id: decode_uuid(r.op_id())?,
                topic_id: decode_uuid(r.topic_id())?,
            })
        }
        fb::BrokerMutationBody::MStepAtg => {
            let r = m
                .op_as_mstep_atg()
                .ok_or_else(|| invalid("missing MStepAtg"))?;
            Ok(BrokerMutation::StepAtg {
                parent_node_id: r.parent_node_id(),
                namespace: decode_atg_ns(r.namespace_root())?,
                depth: r.depth(),
                segment: r.segment().unwrap_or_default().to_owned(),
            })
        }
        fb::BrokerMutationBody::MBeginAtgStream => {
            let r = m
                .op_as_mbegin_atg_stream()
                .ok_or_else(|| invalid("missing MBeginAtgStream"))?;
            Ok(BrokerMutation::BeginAtgStream {
                parent_node_id: r.parent_node_id(),
                route_hash: r.route_hash(),
                route_pattern: r
                    .route_pattern()
                    .ok_or_else(|| invalid("missing MBeginAtgStream.route_pattern"))?
                    .to_owned(),
                spec: decode_atg_spec(
                    r.spec()
                        .ok_or_else(|| invalid("missing MBeginAtgStream.spec"))?,
                )?,
            })
        }
        fb::BrokerMutationBody::MPublishAtgStream => {
            let r = m
                .op_as_mpublish_atg_stream()
                .ok_or_else(|| invalid("missing MPublishAtgStream"))?;
            Ok(BrokerMutation::PublishAtgStream {
                parent_node_id: r.parent_node_id(),
                route_hash: r.route_hash(),
                stream_id: r.stream_id(),
            })
        }
        fb::BrokerMutationBody::MAcquireGroup => {
            let r = m
                .op_as_macquire_group()
                .ok_or_else(|| invalid("missing MAcquireGroup"))?;
            Ok(BrokerMutation::AcquireGroup {
                group_id: r
                    .group_id()
                    .ok_or_else(|| invalid("missing MAcquireGroup.group_id"))?
                    .to_owned(),
                kafka_epoch: r.kafka_epoch(),
                expected_claim_epoch: r
                    .has_expected_claim_epoch()
                    .then(|| r.expected_claim_epoch()),
            })
        }
        fb::BrokerMutationBody::MBeginGroupUpload => {
            let r = m
                .op_as_mbegin_group_upload()
                .ok_or_else(|| invalid("missing MBeginGroupUpload"))?;
            Ok(BrokerMutation::BeginGroupUpload {
                token: decode_coord_token(
                    r.token()
                        .ok_or_else(|| invalid("missing MBeginGroupUpload.token"))?,
                )?,
                base_version: r.base_version(),
                persist_seq: r.persist_seq(),
                upload_id: decode_uuid(r.upload_id())?,
            })
        }
        fb::BrokerMutationBody::MAbortGroupUpload => {
            let r = m
                .op_as_mabort_group_upload()
                .ok_or_else(|| invalid("missing MAbortGroupUpload"))?;
            Ok(BrokerMutation::AbortGroupUpload {
                token: decode_coord_token(
                    r.token()
                        .ok_or_else(|| invalid("missing MAbortGroupUpload.token"))?,
                )?,
                upload_id: decode_uuid(r.upload_id())?,
            })
        }
        fb::BrokerMutationBody::MPutGroupSnapshot => {
            let r = m
                .op_as_mput_group_snapshot()
                .ok_or_else(|| invalid("missing MPutGroupSnapshot"))?;
            let mut members = Vec::new();
            if let Some(vec) = r.members() {
                for item in vec.iter() {
                    members.push(decode_group_member(item)?);
                }
            }
            Ok(BrokerMutation::PutGroupSnapshot {
                token: decode_coord_token(
                    r.token()
                        .ok_or_else(|| invalid("missing MPutGroupSnapshot.token"))?,
                )?,
                base_version: r.base_version(),
                persist_seq: r.persist_seq(),
                state_version: r.state_version(),
                header: decode_group_header(
                    r.header()
                        .ok_or_else(|| invalid("missing MPutGroupSnapshot.header"))?,
                )?,
                members,
            })
        }
        fb::BrokerMutationBody::MAckGroupUploadRetired => {
            let r = m
                .op_as_mack_group_upload_retired()
                .ok_or_else(|| invalid("missing MAckGroupUploadRetired"))?;
            Ok(BrokerMutation::AckGroupUploadRetired {
                upload_id: decode_uuid(r.upload_id())?,
            })
        }
        fb::BrokerMutationBody::MCommitOffsets => {
            let r = m
                .op_as_mcommit_offsets()
                .ok_or_else(|| invalid("missing MCommitOffsets"))?;
            let mut entries = Vec::new();
            if let Some(vec) = r.entries() {
                for item in vec.iter() {
                    entries.push(decode_offset_commit_item(item)?);
                }
            }
            Ok(BrokerMutation::CommitOffsets {
                token: decode_coord_token(
                    r.token()
                        .ok_or_else(|| invalid("missing MCommitOffsets.token"))?,
                )?,
                group_version: r.group_version(),
                expected_offset_revision: r.expected_offset_revision(),
                generation_id: r.generation_id(),
                member_id: r.member_id().unwrap_or_default().to_owned(),
                group_instance_id: r.group_instance_id().map(str::to_owned),
                entries,
            })
        }
        fb::BrokerMutationBody::MReserveProducerBlock => Ok(BrokerMutation::ReserveProducerBlock),
        fb::BrokerMutationBody::MRecordRoutesCleared => {
            let r = m
                .op_as_mrecord_routes_cleared()
                .ok_or_else(|| invalid("missing MRecordRoutesCleared"))?;
            Ok(BrokerMutation::RecordRoutesCleared {
                target: decode_peer(
                    r.target()
                        .ok_or_else(|| invalid("missing MRecordRoutesCleared.target"))?,
                ),
                died_at_ms: r.died_at_ms(),
            })
        }
        fb::BrokerMutationBody::MBeginVersion => {
            let r = m
                .op_as_mbegin_version()
                .ok_or_else(|| invalid("missing MBeginVersion"))?;
            Ok(BrokerMutation::BeginVersion(decode_begin_version(
                r.req()
                    .ok_or_else(|| invalid("missing MBeginVersion.req"))?,
            )?))
        }
        fb::BrokerMutationBody::MPutPart => {
            let r = m
                .op_as_mput_part()
                .ok_or_else(|| invalid("missing MPutPart"))?;
            Ok(BrokerMutation::PutPart(decode_put_part(
                r.req().ok_or_else(|| invalid("missing MPutPart.req"))?,
            )?))
        }
        fb::BrokerMutationBody::MCommitVersion => {
            let r = m
                .op_as_mcommit_version()
                .ok_or_else(|| invalid("missing MCommitVersion"))?;
            Ok(BrokerMutation::CommitVersion(decode_commit_version(
                r.req()
                    .ok_or_else(|| invalid("missing MCommitVersion.req"))?,
            )?))
        }
        fb::BrokerMutationBody::MAbortVersion => {
            let r = m
                .op_as_mabort_version()
                .ok_or_else(|| invalid("missing MAbortVersion"))?;
            Ok(BrokerMutation::AbortVersion(decode_abort_version(
                r.req()
                    .ok_or_else(|| invalid("missing MAbortVersion.req"))?,
            )?))
        }
        _ => Err(invalid("unknown BrokerMutationBody")),
    }
}
