//! FlatBuffers decoder for `BrokerResult`.

use bytes::Bytes;

use super::super::primitives::*;
use crate::broker::{
    AcquireGroupResult, AtgPage, BeginAtgStreamResult, BeginTopicResult, BeginVersionResult,
    BindingsPage, BrokerPolicyResult, BrokerResult, ChangeBindingsResult, CollectDeathsResult,
    CommitOffsetsResult, CommitVersionResult, DeathAndNowResult, DeathCandidatesPage,
    DescribedGroupResult, FetchOffsetsPage, ListedGroupsPage, LivePeersPage,
    PendingRouteCleanupsPage, PendingTopicsPage, ProducerBlockResult, PublishAtgStreamResult,
    PublishTopicResult, PurgeTopicPageResult, PutGroupSnapshotResult, PutPartResult,
    ReadBlobChunkResult, ReadGroupResult, RecordPartitionResult, RegisterOutcome, RenewOutcome,
    RetiredGroupUploadsPage, StepAtgResult, TopicLookupResult, TopicsPage,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::decode_uuid;
use crate::{Result, invalid};

pub(in super::super) fn decode_result(r: fb::ReplyBroker<'_>) -> Result<BrokerResult> {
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
                ever_served_mqtt: x.ever_served_mqtt(),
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
                ever_served_mqtt: x.ever_served_mqtt(),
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
                highest_persist_seq: x.highest_persist_seq(),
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
        fb::BrokerResultBody::RPendingRouteCleanups => {
            let x = r
                .result_as_rpending_route_cleanups()
                .ok_or_else(|| invalid("missing RPendingRouteCleanups"))?;
            let mut entries = Vec::new();
            if let Some(vec) = x.entries() {
                for item in vec.iter() {
                    entries.push(decode_pending_route_cleanup(item)?);
                }
            }
            Ok(BrokerResult::PendingRouteCleanups(
                PendingRouteCleanupsPage {
                    entries,
                    next: x.next().map(decode_cursor),
                },
            ))
        }
        fb::BrokerResultBody::RRetiredGroupUploads => {
            let x = r
                .result_as_rretired_group_uploads()
                .ok_or_else(|| invalid("missing RRetiredGroupUploads"))?;
            let mut entries = Vec::new();
            if let Some(vec) = x.entries() {
                for item in vec.iter() {
                    entries.push(decode_retired_group_upload(item)?);
                }
            }
            Ok(BrokerResult::RetiredGroupUploads(RetiredGroupUploadsPage {
                entries,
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
