//! FlatBuffers encoder/decoder for `BrokerResult` and `BrokerError`.

mod decode;
mod error;

pub(super) use self::decode::decode_result;
pub(super) use self::error::{decode_error, encode_error};

use flatbuffers::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};

use super::primitives::*;
use crate::broker::BrokerResult;
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::encode_uuid;

pub(super) fn encode_result<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    res: &BrokerResult,
) -> (fb::BrokerResultBody, WIPOffset<UnionWIPOffset>) {
    match res {
        BrokerResult::Ack => {
            let t = fb::RAck::create(fbb, &fb::RAckArgs {});
            (fb::BrokerResultBody::RAck, t.as_union_value())
        }
        BrokerResult::BrokerPolicy(r) => {
            let policy = encode_policy(fbb, &r.policy);
            let t = fb::RBrokerPolicy::create(
                fbb,
                &fb::RBrokerPolicyArgs {
                    policy: Some(policy),
                    now_ms: r.now_ms,
                    membership_epoch: r.membership_epoch,
                    kafka_epoch: r.kafka_epoch,
                    ever_served_mqtt: r.ever_served_mqtt,
                },
            );
            (fb::BrokerResultBody::RBrokerPolicy, t.as_union_value())
        }
        BrokerResult::Registration(rec) => {
            let record = rec.as_ref().map(|r| encode_node_record(fbb, r));
            let t = fb::RRegistration::create(fbb, &fb::RRegistrationArgs { record });
            (fb::BrokerResultBody::RRegistration, t.as_union_value())
        }
        BrokerResult::BootStatus(s) => {
            let status = encode_boot_status(fbb, s);
            let t = fb::RBootStatus::create(
                fbb,
                &fb::RBootStatusArgs {
                    status: Some(status),
                },
            );
            (fb::BrokerResultBody::RBootStatus, t.as_union_value())
        }
        BrokerResult::RegistrationStatus(s) => {
            let status = encode_registration_status(fbb, s);
            let t = fb::RRegistrationStatus::create(
                fbb,
                &fb::RRegistrationStatusArgs {
                    status: Some(status),
                },
            );
            (
                fb::BrokerResultBody::RRegistrationStatus,
                t.as_union_value(),
            )
        }
        BrokerResult::Register(r) => {
            let peer = encode_peer(fbb, r.peer);
            let t = fb::RRegister::create(
                fbb,
                &fb::RRegisterArgs {
                    peer: Some(peer),
                    membership_epoch: r.membership_epoch,
                    kafka_epoch: r.kafka_epoch,
                    broker_ttl_ms: r.broker_ttl_ms,
                    committed_at_ms: r.committed_at_ms,
                },
            );
            (fb::BrokerResultBody::RRegister, t.as_union_value())
        }
        BrokerResult::Renew(r) => {
            let t = fb::RRenew::create(
                fbb,
                &fb::RRenewArgs {
                    renewal_seq: r.renewal_seq,
                    committed_at_ms: r.committed_at_ms,
                    membership_epoch: r.membership_epoch,
                    kafka_epoch: r.kafka_epoch,
                },
            );
            (fb::BrokerResultBody::RRenew, t.as_union_value())
        }
        BrokerResult::LivePeers(p) => {
            let peer_offsets: Vec<_> = p.peers.iter().map(|n| encode_node_record(fbb, n)).collect();
            let peers = fbb.create_vector(&peer_offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RLivePeers::create(
                fbb,
                &fb::RLivePeersArgs {
                    membership_epoch: p.membership_epoch,
                    kafka_epoch: p.kafka_epoch,
                    eval_time_ms: p.eval_time_ms,
                    ever_served_mqtt: p.ever_served_mqtt,
                    peers: Some(peers),
                    next,
                },
            );
            (fb::BrokerResultBody::RLivePeers, t.as_union_value())
        }
        BrokerResult::ClusterNow { now_ms } => {
            let t = fb::RClusterNow::create(fbb, &fb::RClusterNowArgs { now_ms: *now_ms });
            (fb::BrokerResultBody::RClusterNow, t.as_union_value())
        }
        BrokerResult::DeathAndNow(r) => {
            let t = fb::RDeathAndNow::create(
                fbb,
                &fb::RDeathAndNowArgs {
                    has_died_at_ms: r.died_at_ms.is_some(),
                    died_at_ms: r.died_at_ms.unwrap_or(0),
                    now_ms: r.now_ms,
                },
            );
            (fb::BrokerResultBody::RDeathAndNow, t.as_union_value())
        }
        BrokerResult::DeathCandidates(p) => {
            let cand_offsets: Vec<_> = p
                .candidates
                .iter()
                .map(|c| encode_death_candidate(fbb, *c))
                .collect();
            let candidates = fbb.create_vector(&cand_offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RDeathCandidates::create(
                fbb,
                &fb::RDeathCandidatesArgs {
                    now_ms: p.now_ms,
                    candidates: Some(candidates),
                    next,
                },
            );
            (fb::BrokerResultBody::RDeathCandidates, t.as_union_value())
        }
        BrokerResult::CollectDeaths(r) => {
            let t = fb::RCollectDeaths::create(fbb, &fb::RCollectDeathsArgs { deleted: r.deleted });
            (fb::BrokerResultBody::RCollectDeaths, t.as_union_value())
        }
        BrokerResult::TopicLookup(r) => {
            let topic = r.topic.as_ref().map(|t| encode_topic_descriptor(fbb, t));
            let t = fb::RTopicLookup::create(
                fbb,
                &fb::RTopicLookupArgs {
                    topic_visibility_revision: r.topic_visibility_revision,
                    topic,
                },
            );
            (fb::BrokerResultBody::RTopicLookup, t.as_union_value())
        }
        BrokerResult::Topics(p) => {
            let offsets: Vec<_> = p
                .topics
                .iter()
                .map(|t| encode_topic_descriptor(fbb, t))
                .collect();
            let topics = fbb.create_vector(&offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RTopics::create(
                fbb,
                &fb::RTopicsArgs {
                    topic_visibility_revision: p.topic_visibility_revision,
                    topics: Some(topics),
                    next,
                },
            );
            (fb::BrokerResultBody::RTopics, t.as_union_value())
        }
        BrokerResult::TopicWork(w) => {
            let work = w.as_ref().map(|x| encode_topic_work(fbb, x));
            let t = fb::RTopicWork::create(fbb, &fb::RTopicWorkArgs { work });
            (fb::BrokerResultBody::RTopicWork, t.as_union_value())
        }
        BrokerResult::PendingTopics(p) => {
            let offsets: Vec<_> = p.topics.iter().map(|w| encode_topic_work(fbb, w)).collect();
            let topics = fbb.create_vector(&offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RPendingTopics::create(
                fbb,
                &fb::RPendingTopicsArgs {
                    topics: Some(topics),
                    next,
                },
            );
            (fb::BrokerResultBody::RPendingTopics, t.as_union_value())
        }
        BrokerResult::Bindings(p) => {
            let offsets: Vec<_> = p
                .bindings
                .iter()
                .map(|b| encode_binding_record(fbb, b))
                .collect();
            let bindings = fbb.create_vector(&offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RBindings::create(
                fbb,
                &fb::RBindingsArgs {
                    bindings_revision: p.bindings_revision,
                    bindings: Some(bindings),
                    next,
                },
            );
            (fb::BrokerResultBody::RBindings, t.as_union_value())
        }
        BrokerResult::BeginTopic(r) => {
            let topic_id = encode_uuid(fbb, &r.topic_id);
            let op_id = encode_uuid(fbb, &r.op_id);
            let token = encode_token(fbb, r.token);
            let t = fb::RBeginTopic::create(
                fbb,
                &fb::RBeginTopicArgs {
                    topic_id: Some(topic_id),
                    op_id: Some(op_id),
                    token: Some(token),
                    bindings_gen: r.bindings_gen,
                    topic_version: r.topic_version,
                },
            );
            (fb::BrokerResultBody::RBeginTopic, t.as_union_value())
        }
        BrokerResult::RecordPartition(r) => {
            let t = fb::RRecordPartition::create(
                fbb,
                &fb::RRecordPartitionArgs {
                    recorded_count: r.recorded_count,
                    topic_version: r.topic_version,
                },
            );
            (fb::BrokerResultBody::RRecordPartition, t.as_union_value())
        }
        BrokerResult::PublishTopic(r) => {
            let t = fb::RPublishTopic::create(
                fbb,
                &fb::RPublishTopicArgs {
                    topic_version: r.topic_version,
                    topic_visibility_revision: r.topic_visibility_revision,
                    bindings_version: r.bindings_version,
                },
            );
            (fb::BrokerResultBody::RPublishTopic, t.as_union_value())
        }
        BrokerResult::ChangeBindings(r) => {
            let t = fb::RChangeBindings::create(
                fbb,
                &fb::RChangeBindingsArgs {
                    topic_version: r.topic_version,
                    active_bindings_gen: r.active_bindings_gen,
                    bindings_version: r.bindings_version,
                },
            );
            (fb::BrokerResultBody::RChangeBindings, t.as_union_value())
        }
        BrokerResult::PurgeTopicPage(r) => {
            let next = r.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RPurgeTopicPage::create(
                fbb,
                &fb::RPurgeTopicPageArgs {
                    offsets_deleted: r.offsets_deleted,
                    bindings_deleted: r.bindings_deleted,
                    partitions_deleted: r.partitions_deleted,
                    done: r.done,
                    next,
                },
            );
            (fb::BrokerResultBody::RPurgeTopicPage, t.as_union_value())
        }
        BrokerResult::StepAtg(r) => {
            let t = fb::RStepAtg::create(
                fbb,
                &fb::RStepAtgArgs {
                    child_node_id: r.child_node_id,
                    used_wildcard: r.used_wildcard,
                    atg_epoch: r.atg_epoch,
                },
            );
            (fb::BrokerResultBody::RStepAtg, t.as_union_value())
        }
        BrokerResult::BeginAtgStream(r) => {
            let spec = encode_atg_spec(fbb, r.spec);
            let t = fb::RBeginAtgStream::create(
                fbb,
                &fb::RBeginAtgStreamArgs {
                    state: encode_atg_state(r.state),
                    has_stream_id: r.stream_id.is_some(),
                    stream_id: r.stream_id.unwrap_or(0),
                    spec: Some(spec),
                },
            );
            (fb::BrokerResultBody::RBeginAtgStream, t.as_union_value())
        }
        BrokerResult::PublishAtgStream(r) => {
            let t = fb::RPublishAtgStream::create(
                fbb,
                &fb::RPublishAtgStreamArgs {
                    stream_id: r.stream_id,
                    won_race: r.won_race,
                    atg_epoch: r.atg_epoch,
                },
            );
            (fb::BrokerResultBody::RPublishAtgStream, t.as_union_value())
        }
        BrokerResult::AtgPage(p) => {
            let offsets: Vec<_> = p
                .entries
                .iter()
                .map(|e| encode_atg_branch_entry(fbb, e))
                .collect();
            let entries = fbb.create_vector(&offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RAtgPage::create(
                fbb,
                &fb::RAtgPageArgs {
                    read_epoch: p.read_epoch,
                    entries: Some(entries),
                    next,
                },
            );
            (fb::BrokerResultBody::RAtgPage, t.as_union_value())
        }
        BrokerResult::PendingAtgStreams { streams, next } => {
            let offsets: Vec<_> = streams
                .iter()
                .map(|s| encode_pending_atg_stream(fbb, s))
                .collect();
            let streams = fbb.create_vector(&offsets);
            let next = next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RPendingAtgStreams::create(
                fbb,
                &fb::RPendingAtgStreamsArgs {
                    streams: Some(streams),
                    next,
                },
            );
            (fb::BrokerResultBody::RPendingAtgStreams, t.as_union_value())
        }
        BrokerResult::AcquireGroup(r) => {
            let token = encode_coord_token(fbb, &r.token);
            let t = fb::RAcquireGroup::create(
                fbb,
                &fb::RAcquireGroupArgs {
                    token: Some(token),
                    group_version: r.group_version,
                    offset_revision: r.offset_revision,
                    highest_persist_seq: r.highest_persist_seq,
                    exists: r.exists,
                },
            );
            (fb::BrokerResultBody::RAcquireGroup, t.as_union_value())
        }
        BrokerResult::ReadGroup(r) => {
            let header = r.header.as_ref().map(|h| encode_group_header(fbb, h));
            let member_offsets: Vec<_> = r
                .members
                .iter()
                .map(|m| encode_group_member(fbb, m))
                .collect();
            let members = fbb.create_vector(&member_offsets);
            let next = r.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RReadGroup::create(
                fbb,
                &fb::RReadGroupArgs {
                    header,
                    group_version: r.group_version,
                    offset_revision: r.offset_revision,
                    members: Some(members),
                    next,
                },
            );
            (fb::BrokerResultBody::RReadGroup, t.as_union_value())
        }
        BrokerResult::PutGroupSnapshot(r) => {
            let t = fb::RPutGroupSnapshot::create(
                fbb,
                &fb::RPutGroupSnapshotArgs {
                    group_version: r.group_version,
                },
            );
            (fb::BrokerResultBody::RPutGroupSnapshot, t.as_union_value())
        }
        BrokerResult::ListedGroups(p) => {
            let offsets: Vec<_> = p
                .groups
                .iter()
                .map(|g| encode_listed_group(fbb, g))
                .collect();
            let groups = fbb.create_vector(&offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RListedGroups::create(
                fbb,
                &fb::RListedGroupsArgs {
                    groups_revision: p.groups_revision,
                    groups: Some(groups),
                    next,
                },
            );
            (fb::BrokerResultBody::RListedGroups, t.as_union_value())
        }
        BrokerResult::DescribedGroup(r) => {
            let header = r.header.as_ref().map(|h| encode_group_header(fbb, h));
            let member_offsets: Vec<_> = r
                .members
                .iter()
                .map(|m| encode_group_member(fbb, m))
                .collect();
            let members = fbb.create_vector(&member_offsets);
            let next = r.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RDescribedGroup::create(
                fbb,
                &fb::RDescribedGroupArgs {
                    header,
                    group_version: r.group_version,
                    members: Some(members),
                    next,
                },
            );
            (fb::BrokerResultBody::RDescribedGroup, t.as_union_value())
        }
        BrokerResult::CommitOffsets(r) => {
            let statuses: Vec<_> = r
                .item_statuses
                .iter()
                .map(|s| encode_offset_item_status(*s))
                .collect();
            let item_statuses = fbb.create_vector(&statuses);
            let t = fb::RCommitOffsets::create(
                fbb,
                &fb::RCommitOffsetsArgs {
                    group_version: r.group_version,
                    offset_revision: r.offset_revision,
                    item_statuses: Some(item_statuses),
                },
            );
            (fb::BrokerResultBody::RCommitOffsets, t.as_union_value())
        }
        BrokerResult::FetchOffsets(p) => {
            let offsets: Vec<_> = p
                .entries
                .iter()
                .map(|e| encode_fetched_offset(fbb, e))
                .collect();
            let entries = fbb.create_vector(&offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RFetchOffsets::create(
                fbb,
                &fb::RFetchOffsetsArgs {
                    offset_revision: p.offset_revision,
                    topic_visibility_revision: p.topic_visibility_revision,
                    entries: Some(entries),
                    next,
                },
            );
            (fb::BrokerResultBody::RFetchOffsets, t.as_union_value())
        }
        BrokerResult::ProducerBlock(r) => {
            let t = fb::RProducerBlock::create(
                fbb,
                &fb::RProducerBlockArgs {
                    start_inclusive: r.start_inclusive,
                    end_exclusive: r.end_exclusive,
                },
            );
            (fb::BrokerResultBody::RProducerBlock, t.as_union_value())
        }
        BrokerResult::PendingRouteCleanups(p) => {
            let entry_offsets: Vec<_> = p
                .entries
                .iter()
                .map(|e| encode_pending_route_cleanup(fbb, e))
                .collect();
            let entries = fbb.create_vector(&entry_offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RPendingRouteCleanups::create(
                fbb,
                &fb::RPendingRouteCleanupsArgs {
                    entries: Some(entries),
                    next,
                },
            );
            (
                fb::BrokerResultBody::RPendingRouteCleanups,
                t.as_union_value(),
            )
        }
        BrokerResult::RetiredGroupUploads(p) => {
            let entry_offsets: Vec<_> = p
                .entries
                .iter()
                .map(|e| encode_retired_group_upload(fbb, e))
                .collect();
            let entries = fbb.create_vector(&entry_offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RRetiredGroupUploads::create(
                fbb,
                &fb::RRetiredGroupUploadsArgs {
                    entries: Some(entries),
                    next,
                },
            );
            (
                fb::BrokerResultBody::RRetiredGroupUploads,
                t.as_union_value(),
            )
        }
        BrokerResult::BeginVersion(r) => {
            let t = fb::RBeginVersion::create(
                fbb,
                &fb::RBeginVersionArgs {
                    staged_version: r.staged_version,
                },
            );
            (fb::BrokerResultBody::RBeginVersion, t.as_union_value())
        }
        BrokerResult::PutPart(r) => {
            let t = fb::RPutPart::create(
                fbb,
                &fb::RPutPartArgs {
                    staged_version: r.staged_version,
                    next_ordinal: r.next_ordinal,
                },
            );
            (fb::BrokerResultBody::RPutPart, t.as_union_value())
        }
        BrokerResult::CommitVersion(r) => {
            let t = fb::RCommitVersion::create(
                fbb,
                &fb::RCommitVersionArgs {
                    committed_version: r.committed_version,
                },
            );
            (fb::BrokerResultBody::RCommitVersion, t.as_union_value())
        }
        BrokerResult::ReadBlobChunk(r) => {
            let chunk = fbb.create_vector(&r.chunk);
            let t = fb::RReadBlobChunk::create(
                fbb,
                &fb::RReadBlobChunkArgs {
                    total_bytes: r.total_bytes,
                    chunk: Some(chunk),
                    has_more: r.has_more,
                },
            );
            (fb::BrokerResultBody::RReadBlobChunk, t.as_union_value())
        }
    }
}
