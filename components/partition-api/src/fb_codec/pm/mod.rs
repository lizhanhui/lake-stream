//! FlatBuffers encoder/decoder for PM control-plane and peer-forwarding RPCs.

mod broker;
mod catalog;
mod command;
mod fields;
#[cfg(test)]
mod tests;

use flatbuffers::{FlatBufferBuilder, WIPOffset};

use self::broker::{
    decode_reply_broker, decode_req_broker, encode_reply_broker, encode_req_broker,
};

use self::catalog::{
    decode_directory, decode_map, decode_view, encode_directory, encode_map, encode_view,
};
use self::command::{decode_command, encode_command};
use self::fields::{decode_enrollment, encode_enrollment};
use crate::control::{
    Outcome, PmAnswer, PmControlRequest, PmForward, PmPeer, PmReply, PmRequest, PsHeartbeat,
    PsRangeState, PsRangeStatus, Rejection,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_opt_uuid, decode_uuid, encode_uuid};
use crate::{Result, invalid};

fn encode_outcome<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    outcome: &Outcome,
) -> WIPOffset<fb::PmOutcome<'a>> {
    match outcome {
        Ok(revision) => fb::PmOutcome::create(
            fbb,
            &fb::PmOutcomeArgs {
                ok: true,
                revision: *revision,
                rejection: fb::RejectionKind::StaleTerm,
            },
        ),
        Err(rej) => {
            let rejection = match rej {
                Rejection::StaleTerm => fb::RejectionKind::StaleTerm,
                Rejection::StaleRevision => fb::RejectionKind::StaleRevision,
                Rejection::InvalidLayout => fb::RejectionKind::InvalidLayout,
                Rejection::InvalidServer => fb::RejectionKind::InvalidServer,
                Rejection::UnknownPartition => fb::RejectionKind::UnknownPartition,
                Rejection::AlreadyExists => fb::RejectionKind::AlreadyExists,
                Rejection::Busy => fb::RejectionKind::Busy,
                Rejection::StaleAssignment => fb::RejectionKind::StaleAssignment,
                Rejection::InvalidRequest => fb::RejectionKind::InvalidRequest,
                Rejection::RequestMismatch => fb::RejectionKind::RequestMismatch,
                Rejection::Capacity => fb::RejectionKind::Capacity,
            };
            fb::PmOutcome::create(
                fbb,
                &fb::PmOutcomeArgs {
                    ok: false,
                    revision: 0,
                    rejection,
                },
            )
        }
    }
}

fn decode_outcome(o: fb::PmOutcome<'_>) -> Result<Outcome> {
    if o.ok() {
        return Ok(Ok(o.revision()));
    }
    let rej = match o.rejection() {
        fb::RejectionKind::StaleTerm => Rejection::StaleTerm,
        fb::RejectionKind::StaleRevision => Rejection::StaleRevision,
        fb::RejectionKind::InvalidLayout => Rejection::InvalidLayout,
        fb::RejectionKind::InvalidServer => Rejection::InvalidServer,
        fb::RejectionKind::UnknownPartition => Rejection::UnknownPartition,
        fb::RejectionKind::AlreadyExists => Rejection::AlreadyExists,
        fb::RejectionKind::Busy => Rejection::Busy,
        fb::RejectionKind::StaleAssignment => Rejection::StaleAssignment,
        fb::RejectionKind::InvalidRequest => Rejection::InvalidRequest,
        fb::RejectionKind::RequestMismatch => Rejection::RequestMismatch,
        fb::RejectionKind::Capacity => Rejection::Capacity,
        _ => return Err(invalid("unknown RejectionKind")),
    };
    Ok(Err(rej))
}

fn encode_ps_heartbeat<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    h: &PsHeartbeat,
) -> WIPOffset<fb::PsHeartbeatInfo<'a>> {
    let incarnation = encode_uuid(fbb, &h.incarnation);
    let session = encode_uuid(fbb, &h.session);
    let endpoint = fbb.create_string(&h.endpoint);
    let failure_domain = fbb.create_string(&h.failure_domain);
    let range_offsets: Vec<_> = h
        .ranges
        .iter()
        .map(|r| {
            let operation = r.operation.as_ref().map(|op| encode_uuid(fbb, op));
            let error = fbb.create_string(&r.error);
            let state = match r.state {
                PsRangeState::Serving => fb::PsRangeStateKind::Serving,
                PsRangeState::Loading => fb::PsRangeStateKind::Loading,
                PsRangeState::Failed => fb::PsRangeStateKind::Failed,
                PsRangeState::Blocked => fb::PsRangeStateKind::Blocked,
            };
            fb::PsRangeStatusInfo::create(
                fbb,
                &fb::PsRangeStatusInfoArgs {
                    partition_id: r.partition_id,
                    epoch: r.epoch,
                    operation,
                    state,
                    error: Some(error),
                },
            )
        })
        .collect();
    let ranges = fbb.create_vector(&range_offsets);
    fb::PsHeartbeatInfo::create(
        fbb,
        &fb::PsHeartbeatInfoArgs {
            server_id: h.server_id,
            incarnation: Some(incarnation),
            session: Some(session),
            endpoint: Some(endpoint),
            ready: h.ready,
            draining: h.draining,
            failure_domain: Some(failure_domain),
            storage_class: h.storage_class,
            replication_factor: h.replication_factor,
            capacity_ranges: h.capacity_ranges,
            hosted_ranges: h.hosted_ranges,
            supports_managed_failover: h.supports_managed_failover,
            ranges: Some(ranges),
        },
    )
}

fn decode_ps_heartbeat(h: fb::PsHeartbeatInfo<'_>) -> Result<PsHeartbeat> {
    let mut ranges = Vec::new();
    if let Some(entries) = h.ranges() {
        for r in entries {
            let state = match r.state() {
                fb::PsRangeStateKind::Serving => PsRangeState::Serving,
                fb::PsRangeStateKind::Loading => PsRangeState::Loading,
                fb::PsRangeStateKind::Failed => PsRangeState::Failed,
                fb::PsRangeStateKind::Blocked => PsRangeState::Blocked,
                _ => return Err(invalid("unknown PsRangeStateKind")),
            };
            ranges.push(PsRangeStatus {
                partition_id: r.partition_id(),
                epoch: r.epoch(),
                operation: decode_opt_uuid(r.operation())?,
                state,
                error: r.error().unwrap_or_default().to_owned(),
            });
        }
    }
    Ok(PsHeartbeat {
        server_id: h.server_id(),
        incarnation: decode_uuid(h.incarnation())?,
        session: decode_uuid(h.session())?,
        endpoint: h.endpoint().unwrap_or_default().to_owned(),
        ready: h.ready(),
        draining: h.draining(),
        failure_domain: h.failure_domain().unwrap_or_default().to_owned(),
        storage_class: h.storage_class(),
        replication_factor: h.replication_factor(),
        capacity_ranges: h.capacity_ranges(),
        hosted_ranges: h.hosted_ranges(),
        supports_managed_failover: h.supports_managed_failover(),
        ranges,
    })
}

fn encode_pm_request_body<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    req: &PmRequest,
) -> (fb::PmRequestBody, WIPOffset<flatbuffers::UnionWIPOffset>) {
    match req {
        PmRequest::Directory { cluster } => {
            let cluster = fbb.create_string(cluster);
            let r = fb::ReqDirectory::create(
                fbb,
                &fb::ReqDirectoryArgs {
                    cluster: Some(cluster),
                },
            );
            (fb::PmRequestBody::ReqDirectory, r.as_union_value())
        }
        PmRequest::Publish { cluster, command } => {
            let cluster = fbb.create_string(cluster);
            let command = encode_command(fbb, command);
            let r = fb::ReqPublish::create(
                fbb,
                &fb::ReqPublishArgs {
                    cluster: Some(cluster),
                    command: Some(command),
                },
            );
            (fb::PmRequestBody::ReqPublish, r.as_union_value())
        }
        PmRequest::Enroll {
            cluster,
            term,
            expected_revision,
            boot,
        } => {
            let args = fb::ReqEnrollArgs {
                cluster: Some(fbb.create_string(cluster)),
                term: *term,
                expected_revision: *expected_revision,
                boot: Some(encode_enrollment(fbb, boot)),
            };
            let r = fb::ReqEnroll::create(fbb, &args);
            (fb::PmRequestBody::ReqEnroll, r.as_union_value())
        }
        PmRequest::Heartbeat { cluster, report } => {
            let cluster = fbb.create_string(cluster);
            let report = encode_ps_heartbeat(fbb, report);
            let r = fb::ReqHeartbeat::create(
                fbb,
                &fb::ReqHeartbeatArgs {
                    cluster: Some(cluster),
                    report: Some(report),
                },
            );
            (fb::PmRequestBody::ReqHeartbeat, r.as_union_value())
        }
        PmRequest::Broker { cluster, call } => {
            let r = encode_req_broker(fbb, cluster, call);
            (fb::PmRequestBody::ReqBroker, r.as_union_value())
        }
        PmRequest::View => {
            let r = fb::ReqView::create(fbb, &fb::ReqViewArgs {});
            (fb::PmRequestBody::ReqView, r.as_union_value())
        }
        PmRequest::Map => {
            let r = fb::ReqMap::create(fbb, &fb::ReqMapArgs {});
            (fb::PmRequestBody::ReqMap, r.as_union_value())
        }
        PmRequest::Execute(command) => {
            let command = encode_command(fbb, command);
            let r = fb::ReqExecute::create(
                fbb,
                &fb::ReqExecuteArgs {
                    command: Some(command),
                },
            );
            (fb::PmRequestBody::ReqExecute, r.as_union_value())
        }
    }
}

fn decode_pm_request_body(
    req_type: fb::PmRequestBody,
    as_dir: Option<fb::ReqDirectory<'_>>,
    as_pub: Option<fb::ReqPublish<'_>>,
    as_exec: Option<fb::ReqExecute<'_>>,
    as_hb: Option<fb::ReqHeartbeat<'_>>,
    as_enroll: Option<fb::ReqEnroll<'_>>,
    as_broker: Option<fb::ReqBroker<'_>>,
) -> Result<PmRequest> {
    match req_type {
        fb::PmRequestBody::ReqDirectory => {
            let r = as_dir.ok_or_else(|| invalid("missing ReqDirectory"))?;
            Ok(PmRequest::Directory {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqDirectory.cluster"))?
                    .to_owned(),
            })
        }
        fb::PmRequestBody::ReqPublish => {
            let r = as_pub.ok_or_else(|| invalid("missing ReqPublish"))?;
            Ok(PmRequest::Publish {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqPublish.cluster"))?
                    .to_owned(),
                command: decode_command(
                    r.command()
                        .ok_or_else(|| invalid("missing ReqPublish.command"))?,
                )?,
            })
        }
        fb::PmRequestBody::ReqEnroll => {
            let r = as_enroll.ok_or_else(|| invalid("missing ReqEnroll"))?;
            let request = PmRequest::Enroll {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqEnroll.cluster"))?
                    .to_owned(),
                term: r.term(),
                expected_revision: r.expected_revision(),
                boot: decode_enrollment(r.boot())?,
            };
            Ok(request)
        }
        fb::PmRequestBody::ReqHeartbeat => {
            let r = as_hb.ok_or_else(|| invalid("missing ReqHeartbeat"))?;
            Ok(PmRequest::Heartbeat {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqHeartbeat.cluster"))?
                    .to_owned(),
                report: decode_ps_heartbeat(
                    r.report()
                        .ok_or_else(|| invalid("missing ReqHeartbeat.report"))?,
                )?,
            })
        }
        fb::PmRequestBody::ReqView => Ok(PmRequest::View),
        fb::PmRequestBody::ReqMap => Ok(PmRequest::Map),
        fb::PmRequestBody::ReqExecute => {
            let r = as_exec.ok_or_else(|| invalid("missing ReqExecute"))?;
            Ok(PmRequest::Execute(decode_command(
                r.command()
                    .ok_or_else(|| invalid("missing ReqExecute.command"))?,
            )?))
        }
        fb::PmRequestBody::ReqBroker => {
            let r = as_broker.ok_or_else(|| invalid("missing ReqBroker"))?;
            let (cluster, call) = decode_req_broker(r)?;
            Ok(PmRequest::Broker { cluster, call })
        }
        _ => Err(invalid("unknown PmRequestBody")),
    }
}

fn encode_pm_reply_table<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    reply: &PmReply,
) -> WIPOffset<fb::PmControlReply<'a>> {
    let (reply_type, body) = match reply {
        PmReply::Directory(d) => {
            let directory = encode_directory(fbb, d);
            let r = fb::ReplyDirectory::create(
                fbb,
                &fb::ReplyDirectoryArgs {
                    directory: Some(directory),
                },
            );
            (fb::PmReplyBody::ReplyDirectory, r.as_union_value())
        }
        PmReply::View(v) => {
            let view = encode_view(fbb, v);
            let r = fb::ReplyView::create(fbb, &fb::ReplyViewArgs { view: Some(view) });
            (fb::PmReplyBody::ReplyView, r.as_union_value())
        }
        PmReply::Map(m) => {
            let map = encode_map(fbb, m);
            let r = fb::ReplyMap::create(fbb, &fb::ReplyMapArgs { map: Some(map) });
            (fb::PmReplyBody::ReplyMap, r.as_union_value())
        }
        PmReply::Outcome(o) => {
            let outcome = encode_outcome(fbb, o);
            let r = fb::ReplyOutcome::create(
                fbb,
                &fb::ReplyOutcomeArgs {
                    outcome: Some(outcome),
                },
            );
            (fb::PmReplyBody::ReplyOutcome, r.as_union_value())
        }
        PmReply::HeartbeatAck { term } => {
            let r = fb::ReplyHeartbeatAck::create(fbb, &fb::ReplyHeartbeatAckArgs { term: *term });
            (fb::PmReplyBody::ReplyHeartbeatAck, r.as_union_value())
        }
        PmReply::Broker(reply) => {
            let r = encode_reply_broker(fbb, reply);
            (fb::PmReplyBody::ReplyBroker, r.as_union_value())
        }
        PmReply::Unavailable => {
            let r = fb::ReplyUnavailable::create(fbb, &fb::ReplyUnavailableArgs {});
            (fb::PmReplyBody::ReplyUnavailable, r.as_union_value())
        }
    };
    fb::PmControlReply::create(
        fbb,
        &fb::PmControlReplyArgs {
            reply_type,
            reply: Some(body),
        },
    )
}

fn decode_pm_reply_table(reply: fb::PmControlReply<'_>) -> Result<PmReply> {
    match reply.reply_type() {
        fb::PmReplyBody::ReplyDirectory => {
            let r = reply
                .reply_as_reply_directory()
                .ok_or_else(|| invalid("missing ReplyDirectory"))?;
            Ok(PmReply::Directory(decode_directory(
                r.directory()
                    .ok_or_else(|| invalid("missing ReplyDirectory.directory"))?,
            )?))
        }
        fb::PmReplyBody::ReplyView => {
            let r = reply
                .reply_as_reply_view()
                .ok_or_else(|| invalid("missing ReplyView"))?;
            Ok(PmReply::View(decode_view(
                r.view().ok_or_else(|| invalid("missing ReplyView.view"))?,
            )?))
        }
        fb::PmReplyBody::ReplyMap => {
            let r = reply
                .reply_as_reply_map()
                .ok_or_else(|| invalid("missing ReplyMap"))?;
            Ok(PmReply::Map(decode_map(
                r.map().ok_or_else(|| invalid("missing ReplyMap.map"))?,
            )?))
        }
        fb::PmReplyBody::ReplyOutcome => {
            let r = reply
                .reply_as_reply_outcome()
                .ok_or_else(|| invalid("missing ReplyOutcome"))?;
            Ok(PmReply::Outcome(decode_outcome(r.outcome().ok_or_else(
                || invalid("missing ReplyOutcome.outcome"),
            )?)?))
        }
        fb::PmReplyBody::ReplyHeartbeatAck => {
            let r = reply
                .reply_as_reply_heartbeat_ack()
                .ok_or_else(|| invalid("missing ReplyHeartbeatAck"))?;
            Ok(PmReply::HeartbeatAck { term: r.term() })
        }
        fb::PmReplyBody::ReplyBroker => {
            let r = reply
                .reply_as_reply_broker()
                .ok_or_else(|| invalid("missing ReplyBroker"))?;
            Ok(PmReply::Broker(decode_reply_broker(r)?))
        }
        fb::PmReplyBody::ReplyUnavailable => Ok(PmReply::Unavailable),
        _ => Err(invalid("unknown PmControlReply.reply_type")),
    }
}

pub fn encode_control_request(req: &PmControlRequest) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let (request_type, request) = encode_pm_request_body(&mut fbb, &req.request);
    let root = fb::PmControlRequest::create(
        &mut fbb,
        &fb::PmControlRequestArgs {
            has_deadline: req.deadline_ms.is_some(),
            deadline_ms: req.deadline_ms.unwrap_or(0),
            request_type,
            request: Some(request),
        },
    );
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_control_request(buf: &[u8]) -> Result<PmControlRequest> {
    let req = flatbuffers::root::<fb::PmControlRequest<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmControlRequest"))?;
    let request = decode_pm_request_body(
        req.request_type(),
        req.request_as_req_directory(),
        req.request_as_req_publish(),
        req.request_as_req_execute(),
        req.request_as_req_heartbeat(),
        req.request_as_req_enroll(),
        req.request_as_req_broker(),
    )?;
    Ok(PmControlRequest {
        deadline_ms: req.has_deadline().then(|| req.deadline_ms()),
        request,
    })
}

pub fn encode_control_reply(reply: &PmReply) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let root = encode_pm_reply_table(&mut fbb, reply);
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_control_reply(buf: &[u8]) -> Result<PmReply> {
    let reply = flatbuffers::root::<fb::PmControlReply<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmControlReply"))?;
    decode_pm_reply_table(reply)
}

pub fn encode_forward(fwd: &PmForward) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let cluster = fbb.create_string(&fwd.cluster);
    let (request_type, request) = encode_pm_request_body(&mut fbb, &fwd.request);
    let root = fb::PmForward::create(
        &mut fbb,
        &fb::PmForwardArgs {
            cluster: Some(cluster),
            target: fwd.target,
            hop: fwd.hop,
            deadline_ms: fwd.deadline_ms,
            request_type,
            request: Some(request),
        },
    );
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_forward(buf: &[u8]) -> Result<PmForward> {
    let fwd = flatbuffers::root::<fb::PmForward<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmForward"))?;
    let request = decode_pm_request_body(
        fwd.request_type(),
        fwd.request_as_req_directory(),
        fwd.request_as_req_publish(),
        fwd.request_as_req_execute(),
        fwd.request_as_req_heartbeat(),
        fwd.request_as_req_enroll(),
        fwd.request_as_req_broker(),
    )?;
    Ok(PmForward {
        cluster: fwd
            .cluster()
            .ok_or_else(|| invalid("missing PmForward.cluster"))?
            .to_owned(),
        target: fwd.target(),
        hop: fwd.hop(),
        deadline_ms: fwd.deadline_ms(),
        request,
    })
}

pub fn encode_answer(answer: &PmAnswer) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let (kind, reply, hint) = match answer {
        PmAnswer::Done(r) => {
            let reply = encode_pm_reply_table(&mut fbb, r);
            (fb::PmAnswerKind::Done, Some(reply), None)
        }
        PmAnswer::Hint(peer) => {
            let addr = fbb.create_string(&peer.addr);
            let hint = fb::PmPeer::create(
                &mut fbb,
                &fb::PmPeerArgs {
                    id: peer.id,
                    addr: Some(addr),
                },
            );
            (fb::PmAnswerKind::Hint, None, Some(hint))
        }
        PmAnswer::Unavailable => (fb::PmAnswerKind::Unavailable, None, None),
    };
    let root = fb::PmAnswer::create(&mut fbb, &fb::PmAnswerArgs { kind, reply, hint });
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_answer(buf: &[u8]) -> Result<PmAnswer> {
    let ans = flatbuffers::root::<fb::PmAnswer<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmAnswer"))?;
    match ans.kind() {
        fb::PmAnswerKind::Done => {
            let reply = decode_pm_reply_table(
                ans.reply()
                    .ok_or_else(|| invalid("missing PmAnswer.reply"))?,
            )?;
            Ok(PmAnswer::Done(Box::new(reply)))
        }
        fb::PmAnswerKind::Hint => {
            let h = ans.hint().ok_or_else(|| invalid("missing PmAnswer.hint"))?;
            Ok(PmAnswer::Hint(PmPeer {
                id: h.id(),
                addr: h
                    .addr()
                    .ok_or_else(|| invalid("missing PmPeer.addr"))?
                    .to_owned(),
            }))
        }
        fb::PmAnswerKind::Unavailable => Ok(PmAnswer::Unavailable),
        _ => Err(invalid("unknown PmAnswerKind")),
    }
}
