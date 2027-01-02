//! FlatBuffers encoder/decoder for `BrokerResult` and `BrokerError`.

use bytes::Bytes;
use flatbuffers::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};

use super::primitives::*;
use crate::broker::{
    AcquireGroupResult, ApplyRouteDeltaResult, AtgPage, BeginAtgStreamResult, BeginTopicResult,
    BeginVersionResult, BindingsPage, BrokerError, BrokerPolicyResult, BrokerResult,
    ChangeBindingsResult, CollectDeathsResult, CommitOffsetsResult, CommitVersionResult,
    DeathAndNowResult, DeathCandidatesPage, DescribedGroupResult, DropRoutesResult,
    FetchOffsetsPage, ListedGroupsPage, LivePeersPage, PendingTopicsPage, ProducerBlockResult,
    PublishAtgStreamResult, PublishTopicResult, PurgeTopicPageResult, PutGroupSnapshotResult,
    PutPartResult, ReadBlobChunkResult, ReadGroupResult, ReadRoutesPage, RecordPartitionResult,
    RegisterOutcome, RenewOutcome, StepAtgResult, TopicLookupResult, TopicsPage,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_uuid, encode_uuid};
use crate::{Result, invalid};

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
        BrokerResult::ApplyRouteDelta(r) => {
            let t = fb::RApplyRouteDelta::create(
                fbb,
                &fb::RApplyRouteDeltaArgs {
                    route_version: r.route_version,
                },
            );
            (fb::BrokerResultBody::RApplyRouteDelta, t.as_union_value())
        }
        BrokerResult::ReadRoutes(p) => {
            let ordinary = encode_string_vec(fbb, &p.ordinary);
            let shared_offsets: Vec<_> = p
                .shared
                .iter()
                .map(|s| encode_shared_route_entry(fbb, s))
                .collect();
            let shared = fbb.create_vector(&shared_offsets);
            let next = p.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RReadRoutes::create(
                fbb,
                &fb::RReadRoutesArgs {
                    route_version: p.route_version,
                    ordinary: Some(ordinary),
                    shared: Some(shared),
                    next,
                },
            );
            (fb::BrokerResultBody::RReadRoutes, t.as_union_value())
        }
        BrokerResult::DropRoutes(r) => {
            let next = r.next.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::RDropRoutes::create(
                fbb,
                &fb::RDropRoutesArgs {
                    deleted: r.deleted,
                    done: r.done,
                    next,
                },
            );
            (fb::BrokerResultBody::RDropRoutes, t.as_union_value())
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

pub(super) fn decode_result(r: fb::ReplyBroker<'_>) -> Result<BrokerResult> {
    match r.result_type() {
        fb::BrokerResultBody::RAck => Ok(BrokerResult::Ack),
        fb::BrokerResultBody::RBrokerPolicy => {
            let x = r
                .result_as_rbroker_policy()
                .ok_or_else(|| invalid("missing RBrokerPolicy"))?;
            Ok(BrokerResult::BrokerPolicy(BrokerPolicyResult {
                policy: decode_policy(
                    x.policy()
                        .ok_or_else(|| invalid("missing RBrokerPolicy.policy"))?,
                ),
                now_ms: x.now_ms(),
                membership_epoch: x.membership_epoch(),
                kafka_epoch: x.kafka_epoch(),
            }))
        }
        fb::BrokerResultBody::RRegistration => {
            let x = r
                .result_as_rregistration()
                .ok_or_else(|| invalid("missing RRegistration"))?;
            Ok(BrokerResult::Registration(
                x.record().map(decode_node_record).transpose()?,
            ))
        }
        fb::BrokerResultBody::RBootStatus => {
            let x = r
                .result_as_rboot_status()
                .ok_or_else(|| invalid("missing RBootStatus"))?;
            Ok(BrokerResult::BootStatus(decode_boot_status(
                x.status()
                    .ok_or_else(|| invalid("missing RBootStatus.status"))?,
            )?))
        }
        fb::BrokerResultBody::RRegistrationStatus => {
            let x = r
                .result_as_rregistration_status()
                .ok_or_else(|| invalid("missing RRegistrationStatus"))?;
            Ok(BrokerResult::RegistrationStatus(
                decode_registration_status(
                    x.status()
                        .ok_or_else(|| invalid("missing RRegistrationStatus.status"))?,
                )?,
            ))
        }
        fb::BrokerResultBody::RRegister => {
            let x = r
                .result_as_rregister()
                .ok_or_else(|| invalid("missing RRegister"))?;
            Ok(BrokerResult::Register(RegisterOutcome {
                peer: decode_peer(x.peer().ok_or_else(|| invalid("missing RRegister.peer"))?),
                membership_epoch: x.membership_epoch(),
                kafka_epoch: x.kafka_epoch(),
                broker_ttl_ms: x.broker_ttl_ms(),
                committed_at_ms: x.committed_at_ms(),
            }))
        }
        fb::BrokerResultBody::RRenew => {
            let x = r
                .result_as_rrenew()
                .ok_or_else(|| invalid("missing RRenew"))?;
            Ok(BrokerResult::Renew(RenewOutcome {
                renewal_seq: x.renewal_seq(),
                committed_at_ms: x.committed_at_ms(),
                membership_epoch: x.membership_epoch(),
                kafka_epoch: x.kafka_epoch(),
            }))
        }
        fb::BrokerResultBody::RLivePeers => {
            let x = r
                .result_as_rlive_peers()
                .ok_or_else(|| invalid("missing RLivePeers"))?;
            let mut peers = Vec::new();
            if let Some(vec) = x.peers() {
                for item in vec.iter() {
                    peers.push(decode_node_record(item)?);
                }
            }
            Ok(BrokerResult::LivePeers(LivePeersPage {
                membership_epoch: x.membership_epoch(),
                kafka_epoch: x.kafka_epoch(),
                eval_time_ms: x.eval_time_ms(),
                peers,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RClusterNow => {
            let x = r
                .result_as_rcluster_now()
                .ok_or_else(|| invalid("missing RClusterNow"))?;
            Ok(BrokerResult::ClusterNow { now_ms: x.now_ms() })
        }
        fb::BrokerResultBody::RDeathAndNow => {
            let x = r
                .result_as_rdeath_and_now()
                .ok_or_else(|| invalid("missing RDeathAndNow"))?;
            Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                died_at_ms: x.has_died_at_ms().then(|| x.died_at_ms()),
                now_ms: x.now_ms(),
            }))
        }
        fb::BrokerResultBody::RDeathCandidates => {
            let x = r
                .result_as_rdeath_candidates()
                .ok_or_else(|| invalid("missing RDeathCandidates"))?;
            let candidates = x
                .candidates()
                .map(|v| v.iter().map(decode_death_candidate).collect())
                .unwrap_or_default();
            Ok(BrokerResult::DeathCandidates(DeathCandidatesPage {
                now_ms: x.now_ms(),
                candidates,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RCollectDeaths => {
            let x = r
                .result_as_rcollect_deaths()
                .ok_or_else(|| invalid("missing RCollectDeaths"))?;
            Ok(BrokerResult::CollectDeaths(CollectDeathsResult {
                deleted: x.deleted(),
            }))
        }
        fb::BrokerResultBody::RTopicLookup => {
            let x = r
                .result_as_rtopic_lookup()
                .ok_or_else(|| invalid("missing RTopicLookup"))?;
            Ok(BrokerResult::TopicLookup(TopicLookupResult {
                topic_visibility_revision: x.topic_visibility_revision(),
                topic: x.topic().map(decode_topic_descriptor).transpose()?,
            }))
        }
        fb::BrokerResultBody::RTopics => {
            let x = r
                .result_as_rtopics()
                .ok_or_else(|| invalid("missing RTopics"))?;
            let mut topics = Vec::new();
            if let Some(vec) = x.topics() {
                for item in vec.iter() {
                    topics.push(decode_topic_descriptor(item)?);
                }
            }
            Ok(BrokerResult::Topics(TopicsPage {
                topic_visibility_revision: x.topic_visibility_revision(),
                topics,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RTopicWork => {
            let x = r
                .result_as_rtopic_work()
                .ok_or_else(|| invalid("missing RTopicWork"))?;
            Ok(BrokerResult::TopicWork(
                x.work().map(decode_topic_work).transpose()?,
            ))
        }
        fb::BrokerResultBody::RPendingTopics => {
            let x = r
                .result_as_rpending_topics()
                .ok_or_else(|| invalid("missing RPendingTopics"))?;
            let mut topics = Vec::new();
            if let Some(vec) = x.topics() {
                for item in vec.iter() {
                    topics.push(decode_topic_work(item)?);
                }
            }
            Ok(BrokerResult::PendingTopics(PendingTopicsPage {
                topics,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RBindings => {
            let x = r
                .result_as_rbindings()
                .ok_or_else(|| invalid("missing RBindings"))?;
            let mut bindings = Vec::new();
            if let Some(vec) = x.bindings() {
                for item in vec.iter() {
                    bindings.push(decode_binding_record(item)?);
                }
            }
            Ok(BrokerResult::Bindings(BindingsPage {
                bindings_revision: x.bindings_revision(),
                bindings,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RBeginTopic => {
            let x = r
                .result_as_rbegin_topic()
                .ok_or_else(|| invalid("missing RBeginTopic"))?;
            Ok(BrokerResult::BeginTopic(BeginTopicResult {
                topic_id: decode_uuid(x.topic_id())?,
                op_id: decode_uuid(x.op_id())?,
                token: decode_token(
                    x.token()
                        .ok_or_else(|| invalid("missing RBeginTopic.token"))?,
                )?,
                bindings_gen: x.bindings_gen(),
                topic_version: x.topic_version(),
            }))
        }
        fb::BrokerResultBody::RRecordPartition => {
            let x = r
                .result_as_rrecord_partition()
                .ok_or_else(|| invalid("missing RRecordPartition"))?;
            Ok(BrokerResult::RecordPartition(RecordPartitionResult {
                recorded_count: x.recorded_count(),
                topic_version: x.topic_version(),
            }))
        }
        fb::BrokerResultBody::RPublishTopic => {
            let x = r
                .result_as_rpublish_topic()
                .ok_or_else(|| invalid("missing RPublishTopic"))?;
            Ok(BrokerResult::PublishTopic(PublishTopicResult {
                topic_version: x.topic_version(),
                topic_visibility_revision: x.topic_visibility_revision(),
                bindings_version: x.bindings_version(),
            }))
        }
        fb::BrokerResultBody::RChangeBindings => {
            let x = r
                .result_as_rchange_bindings()
                .ok_or_else(|| invalid("missing RChangeBindings"))?;
            Ok(BrokerResult::ChangeBindings(ChangeBindingsResult {
                topic_version: x.topic_version(),
                active_bindings_gen: x.active_bindings_gen(),
                bindings_version: x.bindings_version(),
            }))
        }
        fb::BrokerResultBody::RPurgeTopicPage => {
            let x = r
                .result_as_rpurge_topic_page()
                .ok_or_else(|| invalid("missing RPurgeTopicPage"))?;
            Ok(BrokerResult::PurgeTopicPage(PurgeTopicPageResult {
                offsets_deleted: x.offsets_deleted(),
                bindings_deleted: x.bindings_deleted(),
                partitions_deleted: x.partitions_deleted(),
                done: x.done(),
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RStepAtg => {
            let x = r
                .result_as_rstep_atg()
                .ok_or_else(|| invalid("missing RStepAtg"))?;
            Ok(BrokerResult::StepAtg(StepAtgResult {
                child_node_id: x.child_node_id(),
                used_wildcard: x.used_wildcard(),
                atg_epoch: x.atg_epoch(),
            }))
        }
        fb::BrokerResultBody::RBeginAtgStream => {
            let x = r
                .result_as_rbegin_atg_stream()
                .ok_or_else(|| invalid("missing RBeginAtgStream"))?;
            Ok(BrokerResult::BeginAtgStream(BeginAtgStreamResult {
                state: decode_atg_state(x.state())?,
                stream_id: x.has_stream_id().then(|| x.stream_id()),
                spec: decode_atg_spec(
                    x.spec()
                        .ok_or_else(|| invalid("missing RBeginAtgStream.spec"))?,
                )?,
            }))
        }
        fb::BrokerResultBody::RPublishAtgStream => {
            let x = r
                .result_as_rpublish_atg_stream()
                .ok_or_else(|| invalid("missing RPublishAtgStream"))?;
            Ok(BrokerResult::PublishAtgStream(PublishAtgStreamResult {
                stream_id: x.stream_id(),
                won_race: x.won_race(),
                atg_epoch: x.atg_epoch(),
            }))
        }
        fb::BrokerResultBody::RAtgPage => {
            let x = r
                .result_as_ratg_page()
                .ok_or_else(|| invalid("missing RAtgPage"))?;
            let mut entries = Vec::new();
            if let Some(vec) = x.entries() {
                for item in vec.iter() {
                    entries.push(decode_atg_branch_entry(item)?);
                }
            }
            Ok(BrokerResult::AtgPage(AtgPage {
                read_epoch: x.read_epoch(),
                entries,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RPendingAtgStreams => {
            let x = r
                .result_as_rpending_atg_streams()
                .ok_or_else(|| invalid("missing RPendingAtgStreams"))?;
            let mut streams = Vec::new();
            if let Some(vec) = x.streams() {
                for item in vec.iter() {
                    streams.push(decode_pending_atg_stream(item)?);
                }
            }
            Ok(BrokerResult::PendingAtgStreams {
                streams,
                next: x.next().map(decode_cursor),
            })
        }
        fb::BrokerResultBody::RAcquireGroup => {
            let x = r
                .result_as_racquire_group()
                .ok_or_else(|| invalid("missing RAcquireGroup"))?;
            Ok(BrokerResult::AcquireGroup(AcquireGroupResult {
                token: decode_coord_token(
                    x.token()
                        .ok_or_else(|| invalid("missing RAcquireGroup.token"))?,
                )?,
                group_version: x.group_version(),
                offset_revision: x.offset_revision(),
                exists: x.exists(),
            }))
        }
        fb::BrokerResultBody::RReadGroup => {
            let x = r
                .result_as_rread_group()
                .ok_or_else(|| invalid("missing RReadGroup"))?;
            let mut members = Vec::new();
            if let Some(vec) = x.members() {
                for item in vec.iter() {
                    members.push(decode_group_member(item)?);
                }
            }
            Ok(BrokerResult::ReadGroup(ReadGroupResult {
                header: x.header().map(decode_group_header).transpose()?,
                group_version: x.group_version(),
                offset_revision: x.offset_revision(),
                members,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RPutGroupSnapshot => {
            let x = r
                .result_as_rput_group_snapshot()
                .ok_or_else(|| invalid("missing RPutGroupSnapshot"))?;
            Ok(BrokerResult::PutGroupSnapshot(PutGroupSnapshotResult {
                group_version: x.group_version(),
            }))
        }
        fb::BrokerResultBody::RListedGroups => {
            let x = r
                .result_as_rlisted_groups()
                .ok_or_else(|| invalid("missing RListedGroups"))?;
            let mut groups = Vec::new();
            if let Some(vec) = x.groups() {
                for item in vec.iter() {
                    groups.push(decode_listed_group(item)?);
                }
            }
            Ok(BrokerResult::ListedGroups(ListedGroupsPage {
                groups_revision: x.groups_revision(),
                groups,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RDescribedGroup => {
            let x = r
                .result_as_rdescribed_group()
                .ok_or_else(|| invalid("missing RDescribedGroup"))?;
            let mut members = Vec::new();
            if let Some(vec) = x.members() {
                for item in vec.iter() {
                    members.push(decode_group_member(item)?);
                }
            }
            Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                header: x.header().map(decode_group_header).transpose()?,
                group_version: x.group_version(),
                members,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RCommitOffsets => {
            let x = r
                .result_as_rcommit_offsets()
                .ok_or_else(|| invalid("missing RCommitOffsets"))?;
            let mut item_statuses = Vec::new();
            if let Some(vec) = x.item_statuses() {
                for item in vec.iter() {
                    item_statuses.push(decode_offset_item_status(item)?);
                }
            }
            Ok(BrokerResult::CommitOffsets(CommitOffsetsResult {
                group_version: x.group_version(),
                offset_revision: x.offset_revision(),
                item_statuses,
            }))
        }
        fb::BrokerResultBody::RFetchOffsets => {
            let x = r
                .result_as_rfetch_offsets()
                .ok_or_else(|| invalid("missing RFetchOffsets"))?;
            let mut entries = Vec::new();
            if let Some(vec) = x.entries() {
                for item in vec.iter() {
                    entries.push(decode_fetched_offset(item)?);
                }
            }
            Ok(BrokerResult::FetchOffsets(FetchOffsetsPage {
                offset_revision: x.offset_revision(),
                topic_visibility_revision: x.topic_visibility_revision(),
                entries,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RProducerBlock => {
            let x = r
                .result_as_rproducer_block()
                .ok_or_else(|| invalid("missing RProducerBlock"))?;
            Ok(BrokerResult::ProducerBlock(ProducerBlockResult {
                start_inclusive: x.start_inclusive(),
                end_exclusive: x.end_exclusive(),
            }))
        }
        fb::BrokerResultBody::RApplyRouteDelta => {
            let x = r
                .result_as_rapply_route_delta()
                .ok_or_else(|| invalid("missing RApplyRouteDelta"))?;
            Ok(BrokerResult::ApplyRouteDelta(ApplyRouteDeltaResult {
                route_version: x.route_version(),
            }))
        }
        fb::BrokerResultBody::RReadRoutes => {
            let x = r
                .result_as_rread_routes()
                .ok_or_else(|| invalid("missing RReadRoutes"))?;
            let mut shared = Vec::new();
            if let Some(vec) = x.shared() {
                for item in vec.iter() {
                    shared.push(decode_shared_route_entry(item)?);
                }
            }
            Ok(BrokerResult::ReadRoutes(ReadRoutesPage {
                route_version: x.route_version(),
                ordinary: decode_string_vec(x.ordinary()),
                shared,
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RDropRoutes => {
            let x = r
                .result_as_rdrop_routes()
                .ok_or_else(|| invalid("missing RDropRoutes"))?;
            Ok(BrokerResult::DropRoutes(DropRoutesResult {
                deleted: x.deleted(),
                done: x.done(),
                next: x.next().map(decode_cursor),
            }))
        }
        fb::BrokerResultBody::RBeginVersion => {
            let x = r
                .result_as_rbegin_version()
                .ok_or_else(|| invalid("missing RBeginVersion"))?;
            Ok(BrokerResult::BeginVersion(BeginVersionResult {
                staged_version: x.staged_version(),
            }))
        }
        fb::BrokerResultBody::RPutPart => {
            let x = r
                .result_as_rput_part()
                .ok_or_else(|| invalid("missing RPutPart"))?;
            Ok(BrokerResult::PutPart(PutPartResult {
                staged_version: x.staged_version(),
                next_ordinal: x.next_ordinal(),
            }))
        }
        fb::BrokerResultBody::RCommitVersion => {
            let x = r
                .result_as_rcommit_version()
                .ok_or_else(|| invalid("missing RCommitVersion"))?;
            Ok(BrokerResult::CommitVersion(CommitVersionResult {
                committed_version: x.committed_version(),
            }))
        }
        fb::BrokerResultBody::RReadBlobChunk => {
            let x = r
                .result_as_rread_blob_chunk()
                .ok_or_else(|| invalid("missing RReadBlobChunk"))?;
            Ok(BrokerResult::ReadBlobChunk(ReadBlobChunkResult {
                total_bytes: x.total_bytes(),
                chunk: Bytes::copy_from_slice(x.chunk().map_or(&[][..], |v| v.bytes())),
                has_more: x.has_more(),
            }))
        }
        _ => Err(invalid("unknown BrokerResultBody")),
    }
}

pub(super) fn encode_error<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    err: &BrokerError,
) -> WIPOffset<fb::BrokerErrorFb<'a>> {
    match err {
        BrokerError::Busy => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Busy,
                ..Default::default()
            },
        ),
        BrokerError::Fenced => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Fenced,
                ..Default::default()
            },
        ),
        BrokerError::NotCoordinator => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::NotCoordinator,
                ..Default::default()
            },
        ),
        BrokerError::Conflict { current_version } => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Conflict,
                current_version: *current_version,
                ..Default::default()
            },
        ),
        BrokerError::StaleCursor => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::StaleCursor,
                ..Default::default()
            },
        ),
        BrokerError::Exists => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Exists,
                ..Default::default()
            },
        ),
        BrokerError::TopicAlreadyActive { topic_id } => {
            let topic_id = encode_uuid(fbb, topic_id);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::TopicAlreadyActive,
                    topic_id: Some(topic_id),
                    ..Default::default()
                },
            )
        }
        BrokerError::TopicInProgress {
            state,
            topic_id,
            op_id,
        } => {
            let topic_id = encode_uuid(fbb, topic_id);
            let op_id = encode_uuid(fbb, op_id);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::TopicInProgress,
                    topic_id: Some(topic_id),
                    op_id: Some(op_id),
                    topic_state: encode_topic_state(*state),
                    ..Default::default()
                },
            )
        }
        BrokerError::NotFound => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::NotFound,
                ..Default::default()
            },
        ),
        BrokerError::Invalid { message } => {
            let message = fbb.create_string(message);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::Invalid,
                    message: Some(message),
                    ..Default::default()
                },
            )
        }
        BrokerError::Capacity { message } => {
            let message = fbb.create_string(message);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::Capacity,
                    message: Some(message),
                    ..Default::default()
                },
            )
        }
        BrokerError::RequestMismatch => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::RequestMismatch,
                ..Default::default()
            },
        ),
        BrokerError::Expired => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Expired,
                ..Default::default()
            },
        ),
        BrokerError::InvalidGroupId => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::InvalidGroupId,
                ..Default::default()
            },
        ),
        BrokerError::UnknownMemberId => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::UnknownMemberId,
                ..Default::default()
            },
        ),
        BrokerError::FencedInstanceId => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::FencedInstanceId,
                ..Default::default()
            },
        ),
        BrokerError::IllegalGeneration => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::IllegalGeneration,
                ..Default::default()
            },
        ),
        BrokerError::RebalanceInProgress => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::RebalanceInProgress,
                ..Default::default()
            },
        ),
        BrokerError::UnknownTopicOrPartition => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::UnknownTopicOrPartition,
                ..Default::default()
            },
        ),
    }
}

pub(super) fn decode_error(e: fb::BrokerErrorFb<'_>) -> Result<BrokerError> {
    match e.kind() {
        fb::BrokerErrorKind::Busy => Ok(BrokerError::Busy),
        fb::BrokerErrorKind::Fenced => Ok(BrokerError::Fenced),
        fb::BrokerErrorKind::NotCoordinator => Ok(BrokerError::NotCoordinator),
        fb::BrokerErrorKind::Conflict => Ok(BrokerError::Conflict {
            current_version: e.current_version(),
        }),
        fb::BrokerErrorKind::StaleCursor => Ok(BrokerError::StaleCursor),
        fb::BrokerErrorKind::Exists => Ok(BrokerError::Exists),
        fb::BrokerErrorKind::TopicAlreadyActive => Ok(BrokerError::TopicAlreadyActive {
            topic_id: decode_uuid(e.topic_id())?,
        }),
        fb::BrokerErrorKind::TopicInProgress => Ok(BrokerError::TopicInProgress {
            state: decode_topic_state(e.topic_state())?,
            topic_id: decode_uuid(e.topic_id())?,
            op_id: decode_uuid(e.op_id())?,
        }),
        fb::BrokerErrorKind::NotFound => Ok(BrokerError::NotFound),
        fb::BrokerErrorKind::Invalid => Ok(BrokerError::Invalid {
            message: e.message().unwrap_or_default().to_owned(),
        }),
        fb::BrokerErrorKind::Capacity => Ok(BrokerError::Capacity {
            message: e.message().unwrap_or_default().to_owned(),
        }),
        fb::BrokerErrorKind::RequestMismatch => Ok(BrokerError::RequestMismatch),
        fb::BrokerErrorKind::Expired => Ok(BrokerError::Expired),
        fb::BrokerErrorKind::InvalidGroupId => Ok(BrokerError::InvalidGroupId),
        fb::BrokerErrorKind::UnknownMemberId => Ok(BrokerError::UnknownMemberId),
        fb::BrokerErrorKind::FencedInstanceId => Ok(BrokerError::FencedInstanceId),
        fb::BrokerErrorKind::IllegalGeneration => Ok(BrokerError::IllegalGeneration),
        fb::BrokerErrorKind::RebalanceInProgress => Ok(BrokerError::RebalanceInProgress),
        fb::BrokerErrorKind::UnknownTopicOrPartition => Ok(BrokerError::UnknownTopicOrPartition),
        _ => Err(invalid("unknown BrokerErrorKind")),
    }
}
