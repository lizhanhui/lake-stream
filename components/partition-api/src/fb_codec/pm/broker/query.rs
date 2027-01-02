//! FlatBuffers encoder/decoder for `BrokerQuery`.

use flatbuffers::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};

use super::primitives::*;
use crate::broker::BrokerQuery;
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_opt_uuid, decode_uuid, encode_uuid};
use crate::{Result, invalid};

pub(super) fn encode_query<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    query: &BrokerQuery,
) -> (fb::BrokerQueryBody, WIPOffset<UnionWIPOffset>) {
    match query {
        BrokerQuery::GetBrokerPolicy => {
            let t = fb::QGetBrokerPolicy::create(fbb, &fb::QGetBrokerPolicyArgs {});
            (fb::BrokerQueryBody::QGetBrokerPolicy, t.as_union_value())
        }
        BrokerQuery::GetRegistration { broker_id } => {
            let t = fb::QGetRegistration::create(
                fbb,
                &fb::QGetRegistrationArgs {
                    broker_id: *broker_id,
                },
            );
            (fb::BrokerQueryBody::QGetRegistration, t.as_union_value())
        }
        BrokerQuery::LookupBoot { boot_id } => {
            let boot_id = encode_uuid(fbb, boot_id);
            let t = fb::QLookupBoot::create(
                fbb,
                &fb::QLookupBootArgs {
                    boot_id: Some(boot_id),
                },
            );
            (fb::BrokerQueryBody::QLookupBoot, t.as_union_value())
        }
        BrokerQuery::ListLive { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListLive::create(fbb, &fb::QListLiveArgs { cursor });
            (fb::BrokerQueryBody::QListLive, t.as_union_value())
        }
        BrokerQuery::CheckRegistration { peer } => {
            let peer = encode_peer(fbb, *peer);
            let t = fb::QCheckRegistration::create(
                fbb,
                &fb::QCheckRegistrationArgs { peer: Some(peer) },
            );
            (fb::BrokerQueryBody::QCheckRegistration, t.as_union_value())
        }
        BrokerQuery::ClusterNow => {
            let t = fb::QClusterNow::create(fbb, &fb::QClusterNowArgs {});
            (fb::BrokerQueryBody::QClusterNow, t.as_union_value())
        }
        BrokerQuery::DeathAndNow { target } => {
            let target = encode_peer(fbb, *target);
            let t = fb::QDeathAndNow::create(
                fbb,
                &fb::QDeathAndNowArgs {
                    target: Some(target),
                },
            );
            (fb::BrokerQueryBody::QDeathAndNow, t.as_union_value())
        }
        BrokerQuery::ListDeathCandidates { after, limit } => {
            let after = after.map(|c| encode_death_candidate(fbb, c));
            let t = fb::QListDeathCandidates::create(
                fbb,
                &fb::QListDeathCandidatesArgs {
                    after,
                    limit: *limit,
                },
            );
            (
                fb::BrokerQueryBody::QListDeathCandidates,
                t.as_union_value(),
            )
        }
        BrokerQuery::GetTopic { key } => {
            let key = encode_topic_lookup_key(fbb, key);
            let t = fb::QGetTopic::create(fbb, &fb::QGetTopicArgs { key: Some(key) });
            (fb::BrokerQueryBody::QGetTopic, t.as_union_value())
        }
        BrokerQuery::ListTopics { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListTopics::create(fbb, &fb::QListTopicsArgs { cursor });
            (fb::BrokerQueryBody::QListTopics, t.as_union_value())
        }
        BrokerQuery::GetTopicWork { topic_id } => {
            let topic_id = encode_uuid(fbb, topic_id);
            let t = fb::QGetTopicWork::create(
                fbb,
                &fb::QGetTopicWorkArgs {
                    topic_id: Some(topic_id),
                },
            );
            (fb::BrokerQueryBody::QGetTopicWork, t.as_union_value())
        }
        BrokerQuery::ListPendingTopics { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListPendingTopics::create(fbb, &fb::QListPendingTopicsArgs { cursor });
            (fb::BrokerQueryBody::QListPendingTopics, t.as_union_value())
        }
        BrokerQuery::ListBindings { topic_id, cursor } => {
            let topic_id = topic_id.as_ref().map(|id| encode_uuid(fbb, id));
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListBindings::create(fbb, &fb::QListBindingsArgs { topic_id, cursor });
            (fb::BrokerQueryBody::QListBindings, t.as_union_value())
        }
        BrokerQuery::ReadAtgPage { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QReadAtgPage::create(fbb, &fb::QReadAtgPageArgs { cursor });
            (fb::BrokerQueryBody::QReadAtgPage, t.as_union_value())
        }
        BrokerQuery::ListPendingAtgStreams { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t =
                fb::QListPendingAtgStreams::create(fbb, &fb::QListPendingAtgStreamsArgs { cursor });
            (
                fb::BrokerQueryBody::QListPendingAtgStreams,
                t.as_union_value(),
            )
        }
        BrokerQuery::ReadGroup {
            group_id,
            version,
            cursor,
        } => {
            let group_id = fbb.create_string(group_id);
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QReadGroup::create(
                fbb,
                &fb::QReadGroupArgs {
                    group_id: Some(group_id),
                    has_version: version.is_some(),
                    version: version.unwrap_or(0),
                    cursor,
                },
            );
            (fb::BrokerQueryBody::QReadGroup, t.as_union_value())
        }
        BrokerQuery::ListGroups { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListGroups::create(fbb, &fb::QListGroupsArgs { cursor });
            (fb::BrokerQueryBody::QListGroups, t.as_union_value())
        }
        BrokerQuery::DescribeGroup { group_id, cursor } => {
            let group_id = fbb.create_string(group_id);
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QDescribeGroup::create(
                fbb,
                &fb::QDescribeGroupArgs {
                    group_id: Some(group_id),
                    cursor,
                },
            );
            (fb::BrokerQueryBody::QDescribeGroup, t.as_union_value())
        }
        BrokerQuery::FetchOffsets {
            group_id,
            requested,
            cursor,
        } => {
            let group_id = fbb.create_string(group_id);
            let requested_vec = requested.as_ref().map(|topics| {
                let offsets: Vec<_> = topics
                    .iter()
                    .map(|t| encode_offset_fetch_req_topic(fbb, t))
                    .collect();
                fbb.create_vector(&offsets)
            });
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QFetchOffsets::create(
                fbb,
                &fb::QFetchOffsetsArgs {
                    group_id: Some(group_id),
                    has_requested: requested.is_some(),
                    requested: requested_vec,
                    cursor,
                },
            );
            (fb::BrokerQueryBody::QFetchOffsets, t.as_union_value())
        }
        BrokerQuery::ListPendingRouteCleanups { cursor } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListPendingRouteCleanups::create(
                fbb,
                &fb::QListPendingRouteCleanupsArgs { cursor },
            );
            (
                fb::BrokerQueryBody::QListPendingRouteCleanups,
                t.as_union_value(),
            )
        }
        BrokerQuery::ListRetiredGroupUploads { cursor, limit } => {
            let cursor = cursor.as_ref().map(|c| encode_cursor(fbb, c));
            let t = fb::QListRetiredGroupUploads::create(
                fbb,
                &fb::QListRetiredGroupUploadsArgs {
                    cursor,
                    limit: *limit,
                },
            );
            (
                fb::BrokerQueryBody::QListRetiredGroupUploads,
                t.as_union_value(),
            )
        }
        BrokerQuery::ReadBlobChunk(req) => {
            let req = encode_read_blob_chunk(fbb, req);
            let t = fb::QReadBlobChunk::create(fbb, &fb::QReadBlobChunkArgs { req: Some(req) });
            (fb::BrokerQueryBody::QReadBlobChunk, t.as_union_value())
        }
    }
}

pub(super) fn decode_query(q: fb::BrokerCallQuery<'_>) -> Result<BrokerQuery> {
    match q.query_type() {
        fb::BrokerQueryBody::QGetBrokerPolicy => Ok(BrokerQuery::GetBrokerPolicy),
        fb::BrokerQueryBody::QGetRegistration => {
            let r = q
                .query_as_qget_registration()
                .ok_or_else(|| invalid("missing QGetRegistration"))?;
            Ok(BrokerQuery::GetRegistration {
                broker_id: r.broker_id(),
            })
        }
        fb::BrokerQueryBody::QLookupBoot => {
            let r = q
                .query_as_qlookup_boot()
                .ok_or_else(|| invalid("missing QLookupBoot"))?;
            Ok(BrokerQuery::LookupBoot {
                boot_id: decode_uuid(r.boot_id())?,
            })
        }
        fb::BrokerQueryBody::QListLive => {
            let r = q
                .query_as_qlist_live()
                .ok_or_else(|| invalid("missing QListLive"))?;
            Ok(BrokerQuery::ListLive {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QCheckRegistration => {
            let r = q
                .query_as_qcheck_registration()
                .ok_or_else(|| invalid("missing QCheckRegistration"))?;
            Ok(BrokerQuery::CheckRegistration {
                peer: decode_peer(
                    r.peer()
                        .ok_or_else(|| invalid("missing QCheckRegistration.peer"))?,
                ),
            })
        }
        fb::BrokerQueryBody::QClusterNow => Ok(BrokerQuery::ClusterNow),
        fb::BrokerQueryBody::QDeathAndNow => {
            let r = q
                .query_as_qdeath_and_now()
                .ok_or_else(|| invalid("missing QDeathAndNow"))?;
            Ok(BrokerQuery::DeathAndNow {
                target: decode_peer(
                    r.target()
                        .ok_or_else(|| invalid("missing QDeathAndNow.target"))?,
                ),
            })
        }
        fb::BrokerQueryBody::QListDeathCandidates => {
            let r = q
                .query_as_qlist_death_candidates()
                .ok_or_else(|| invalid("missing QListDeathCandidates"))?;
            Ok(BrokerQuery::ListDeathCandidates {
                after: r.after().map(decode_death_candidate),
                limit: r.limit(),
            })
        }
        fb::BrokerQueryBody::QGetTopic => {
            let r = q
                .query_as_qget_topic()
                .ok_or_else(|| invalid("missing QGetTopic"))?;
            Ok(BrokerQuery::GetTopic {
                key: decode_topic_lookup_key(
                    r.key().ok_or_else(|| invalid("missing QGetTopic.key"))?,
                )?,
            })
        }
        fb::BrokerQueryBody::QListTopics => {
            let r = q
                .query_as_qlist_topics()
                .ok_or_else(|| invalid("missing QListTopics"))?;
            Ok(BrokerQuery::ListTopics {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QGetTopicWork => {
            let r = q
                .query_as_qget_topic_work()
                .ok_or_else(|| invalid("missing QGetTopicWork"))?;
            Ok(BrokerQuery::GetTopicWork {
                topic_id: decode_uuid(r.topic_id())?,
            })
        }
        fb::BrokerQueryBody::QListPendingTopics => {
            let r = q
                .query_as_qlist_pending_topics()
                .ok_or_else(|| invalid("missing QListPendingTopics"))?;
            Ok(BrokerQuery::ListPendingTopics {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QListBindings => {
            let r = q
                .query_as_qlist_bindings()
                .ok_or_else(|| invalid("missing QListBindings"))?;
            Ok(BrokerQuery::ListBindings {
                topic_id: decode_opt_uuid(r.topic_id())?,
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QReadAtgPage => {
            let r = q
                .query_as_qread_atg_page()
                .ok_or_else(|| invalid("missing QReadAtgPage"))?;
            Ok(BrokerQuery::ReadAtgPage {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QListPendingAtgStreams => {
            let r = q
                .query_as_qlist_pending_atg_streams()
                .ok_or_else(|| invalid("missing QListPendingAtgStreams"))?;
            Ok(BrokerQuery::ListPendingAtgStreams {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QReadGroup => {
            let r = q
                .query_as_qread_group()
                .ok_or_else(|| invalid("missing QReadGroup"))?;
            Ok(BrokerQuery::ReadGroup {
                group_id: r
                    .group_id()
                    .ok_or_else(|| invalid("missing QReadGroup.group_id"))?
                    .to_owned(),
                version: r.has_version().then(|| r.version()),
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QListGroups => {
            let r = q
                .query_as_qlist_groups()
                .ok_or_else(|| invalid("missing QListGroups"))?;
            Ok(BrokerQuery::ListGroups {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QDescribeGroup => {
            let r = q
                .query_as_qdescribe_group()
                .ok_or_else(|| invalid("missing QDescribeGroup"))?;
            Ok(BrokerQuery::DescribeGroup {
                group_id: r
                    .group_id()
                    .ok_or_else(|| invalid("missing QDescribeGroup.group_id"))?
                    .to_owned(),
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QFetchOffsets => {
            let r = q
                .query_as_qfetch_offsets()
                .ok_or_else(|| invalid("missing QFetchOffsets"))?;
            let requested = if r.has_requested() {
                let mut topics = Vec::new();
                if let Some(vec) = r.requested() {
                    for item in vec.iter() {
                        topics.push(decode_offset_fetch_req_topic(item)?);
                    }
                }
                Some(topics)
            } else {
                None
            };
            Ok(BrokerQuery::FetchOffsets {
                group_id: r
                    .group_id()
                    .ok_or_else(|| invalid("missing QFetchOffsets.group_id"))?
                    .to_owned(),
                requested,
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QListPendingRouteCleanups => {
            let r = q
                .query_as_qlist_pending_route_cleanups()
                .ok_or_else(|| invalid("missing QListPendingRouteCleanups"))?;
            Ok(BrokerQuery::ListPendingRouteCleanups {
                cursor: r.cursor().map(decode_cursor),
            })
        }
        fb::BrokerQueryBody::QListRetiredGroupUploads => {
            let r = q
                .query_as_qlist_retired_group_uploads()
                .ok_or_else(|| invalid("missing QListRetiredGroupUploads"))?;
            Ok(BrokerQuery::ListRetiredGroupUploads {
                cursor: r.cursor().map(decode_cursor),
                limit: r.limit(),
            })
        }
        fb::BrokerQueryBody::QReadBlobChunk => {
            let r = q
                .query_as_qread_blob_chunk()
                .ok_or_else(|| invalid("missing QReadBlobChunk"))?;
            Ok(BrokerQuery::ReadBlobChunk(decode_read_blob_chunk(
                r.req()
                    .ok_or_else(|| invalid("missing QReadBlobChunk.req"))?,
            )?))
        }
        _ => Err(invalid("unknown BrokerQueryBody")),
    }
}
