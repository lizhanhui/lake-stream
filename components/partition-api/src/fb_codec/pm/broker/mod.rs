//! FlatBuffers encoder/decoder entry points for `PmRequest::Broker` and `PmReply::Broker`.

mod mutation;
mod primitives;
mod query;
mod result;
#[cfg(test)]
mod tests;

use flatbuffers::{FlatBufferBuilder, WIPOffset};

use self::mutation::{decode_mutation, encode_mutation};
use self::primitives::{decode_caller, encode_caller};
use self::query::{decode_query, encode_query};
use self::result::{decode_error, decode_result, encode_error, encode_result};
use crate::broker::{BrokerCall, BrokerMutateRequest, BrokerReply};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_uuid, encode_uuid};
use crate::{Result, invalid};

pub(super) fn encode_req_broker<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    cluster: &str,
    call: &BrokerCall,
) -> WIPOffset<fb::ReqBroker<'a>> {
    let cluster = fbb.create_string(cluster);
    let (call_type, call_body) = match call {
        BrokerCall::Query(q) => {
            let (query_type, query) = encode_query(fbb, q);
            let tbl = fb::BrokerCallQuery::create(
                fbb,
                &fb::BrokerCallQueryArgs {
                    query_type,
                    query: Some(query),
                },
            );
            (fb::BrokerCallBody::BrokerCallQuery, tbl.as_union_value())
        }
        BrokerCall::Mutate(m) => {
            let request_id = encode_uuid(fbb, &m.request_id);
            let caller = encode_caller(fbb, m.caller);
            let (op_type, op) = encode_mutation(fbb, &m.op);
            let tbl = fb::BrokerCallMutate::create(
                fbb,
                &fb::BrokerCallMutateArgs {
                    request_id: Some(request_id),
                    valid_until_ms: m.valid_until_ms,
                    caller: Some(caller),
                    op_type,
                    op: Some(op),
                },
            );
            (fb::BrokerCallBody::BrokerCallMutate, tbl.as_union_value())
        }
    };
    fb::ReqBroker::create(
        fbb,
        &fb::ReqBrokerArgs {
            cluster: Some(cluster),
            call_type,
            call: Some(call_body),
        },
    )
}

pub(super) fn decode_req_broker(r: fb::ReqBroker<'_>) -> Result<(String, BrokerCall)> {
    let cluster = r
        .cluster()
        .ok_or_else(|| invalid("missing ReqBroker.cluster"))?
        .to_owned();
    let call = match r.call_type() {
        fb::BrokerCallBody::BrokerCallQuery => {
            let q = r
                .call_as_broker_call_query()
                .ok_or_else(|| invalid("missing BrokerCallQuery"))?;
            BrokerCall::Query(decode_query(q)?)
        }
        fb::BrokerCallBody::BrokerCallMutate => {
            let m = r
                .call_as_broker_call_mutate()
                .ok_or_else(|| invalid("missing BrokerCallMutate"))?;
            let req = BrokerMutateRequest {
                request_id: decode_uuid(m.request_id())?,
                valid_until_ms: m.valid_until_ms(),
                caller: decode_caller(
                    m.caller()
                        .ok_or_else(|| invalid("missing BrokerCallMutate.caller"))?,
                )?,
                op: decode_mutation(m)?,
            };
            BrokerCall::Mutate(req)
        }
        _ => return Err(invalid("unknown BrokerCallBody")),
    };
    Ok((cluster, call))
}

pub(super) fn encode_reply_broker<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    reply: &BrokerReply,
) -> WIPOffset<fb::ReplyBroker<'a>> {
    match reply {
        BrokerReply::Ok { result, replay } => {
            let (result_type, body) = encode_result(fbb, result);
            fb::ReplyBroker::create(
                fbb,
                &fb::ReplyBrokerArgs {
                    ok: true,
                    replay: *replay,
                    result_type,
                    result: Some(body),
                    error: None,
                },
            )
        }
        BrokerReply::Rejected(err) => {
            let error = encode_error(fbb, err);
            fb::ReplyBroker::create(
                fbb,
                &fb::ReplyBrokerArgs {
                    ok: false,
                    replay: false,
                    result_type: fb::BrokerResultBody::NONE,
                    result: None,
                    error: Some(error),
                },
            )
        }
    }
}

pub(super) fn decode_reply_broker(r: fb::ReplyBroker<'_>) -> Result<BrokerReply> {
    if r.ok() {
        Ok(BrokerReply::Ok {
            result: decode_result(r)?,
            replay: r.replay(),
        })
    } else {
        let err = decode_error(
            r.error()
                .ok_or_else(|| invalid("missing ReplyBroker.error"))?,
        )?;
        Ok(BrokerReply::Rejected(err))
    }
}
