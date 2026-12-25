//! FlatBuffers encoder/decoder for PS data-plane [`Request`] and [`Reply`].

use bytes::Bytes;
use flatbuffers::{FlatBufferBuilder, WIPOffset};

use crate::fb::lake_stream::partition as fb;
use crate::rpc::{Operation, Reply, Request, Response};
use crate::{
    ClosedSnafu, Condition, ConflictSnafu, CorruptSnafu, Cursor, DeadlineSnafu, Error,
    InvalidSnafu, LocalCursor, MixedGroupsSnafu, Mutation, MutationAction, OverloadedSnafu, Page,
    PageLimit, Query, Record, RequestMismatchSnafu, Result, Scan, StaleCursorSnafu,
    StaleRouteSnafu, StorageSnafu, TableId, UnavailableSnafu, UnknownOutcomeSnafu,
    WrongPartitionSnafu, invalid,
};

use super::{
    decode_assignment, decode_bytes, decode_key, decode_partition_key, decode_uuid,
    encode_assignment, encode_key, encode_partition_key, encode_uuid,
};

fn encode_record<'a>(fbb: &mut FlatBufferBuilder<'a>, r: &Record) -> WIPOffset<fb::Record<'a>> {
    let value = fbb.create_vector(&r.value);
    fb::Record::create(
        fbb,
        &fb::RecordArgs {
            value: Some(value),
            revision: r.revision,
            has_expires_at: r.expires_at_ms.is_some(),
            expires_at_ms: r.expires_at_ms.unwrap_or(0),
        },
    )
}

fn decode_payload_bytes(
    backing: Option<&Bytes>,
    vec: Option<flatbuffers::Vector<'_, u8>>,
) -> Bytes {
    match vec {
        Some(v) => {
            let slice = v.bytes();
            if let Some(buf) = backing
                && slice.len().saturating_mul(2) >= buf.len()
            {
                return buf.slice_ref(slice);
            }
            Bytes::copy_from_slice(slice)
        }
        None => Bytes::new(),
    }
}

fn decode_record(r: fb::Record<'_>, backing: Option<&Bytes>) -> Record {
    Record {
        value: decode_payload_bytes(backing, r.value()),
        revision: r.revision(),
        expires_at_ms: r.has_expires_at().then(|| r.expires_at_ms()),
    }
}

fn encode_mutation<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    m: &Mutation,
) -> WIPOffset<fb::Mutation<'a>> {
    let key = encode_key(fbb, &m.key);
    let (condition_kind, condition_revision) = match m.condition {
        Condition::Any => (fb::ConditionKind::Any, 0),
        Condition::Absent => (fb::ConditionKind::Absent, 0),
        Condition::Revision(rev) => (fb::ConditionKind::Revision, rev),
    };
    let (kind, value) = match &m.action {
        MutationAction::Put(v) => (fb::MutationKind::Put, Some(fbb.create_vector(v))),
        MutationAction::Delete => (fb::MutationKind::Delete, None),
        MutationAction::Check => (fb::MutationKind::Check, None),
    };
    fb::Mutation::create(
        fbb,
        &fb::MutationArgs {
            key: Some(key),
            condition_kind,
            condition_revision,
            kind,
            value,
            has_expires_at: m.expires_at_ms.is_some(),
            expires_at_ms: m.expires_at_ms.unwrap_or(0),
        },
    )
}

fn decode_mutation(m: fb::Mutation<'_>, backing: Option<&Bytes>) -> Result<Mutation> {
    let key = decode_key(m.key().ok_or_else(|| invalid("missing Mutation.key"))?)?;
    let condition = match m.condition_kind() {
        fb::ConditionKind::Any => Condition::Any,
        fb::ConditionKind::Absent => Condition::Absent,
        fb::ConditionKind::Revision => Condition::Revision(m.condition_revision()),
        _ => return Err(invalid("unknown Mutation.condition_kind")),
    };
    let action = match m.kind() {
        fb::MutationKind::Put => MutationAction::Put(decode_payload_bytes(backing, m.value())),
        fb::MutationKind::Delete => MutationAction::Delete,
        fb::MutationKind::Check => MutationAction::Check,
        _ => return Err(invalid("unknown Mutation.kind")),
    };
    let expires_at_ms = m.has_expires_at().then(|| m.expires_at_ms());
    Ok(Mutation {
        key,
        condition,
        action,
        expires_at_ms,
    })
}

fn encode_query<'a>(fbb: &mut FlatBufferBuilder<'a>, q: &Query) -> WIPOffset<fb::Query<'a>> {
    let (scan_type, scan) = match &q.scan {
        Scan::Prefix { namespace, prefix } => {
            let prefix = fbb.create_vector(prefix);
            let s = fb::ScanPrefix::create(
                fbb,
                &fb::ScanPrefixArgs {
                    namespace_id: *namespace,
                    prefix: Some(prefix),
                },
            );
            (fb::ScanSpec::ScanPrefix, s.as_union_value())
        }
        Scan::Range {
            namespace,
            start,
            end,
        } => {
            let start = fbb.create_vector(start);
            let end = fbb.create_vector(end);
            let s = fb::ScanRange::create(
                fbb,
                &fb::ScanRangeArgs {
                    namespace_id: *namespace,
                    start: Some(start),
                    end: Some(end),
                },
            );
            (fb::ScanSpec::ScanRange, s.as_union_value())
        }
        Scan::Rows { partition, prefix } => {
            let partition = encode_partition_key(fbb, partition);
            let prefix = fbb.create_vector(prefix);
            let s = fb::ScanRows::create(
                fbb,
                &fb::ScanRowsArgs {
                    partition: Some(partition),
                    prefix: Some(prefix),
                },
            );
            (fb::ScanSpec::ScanRows, s.as_union_value())
        }
        Scan::RowRange {
            partition,
            start,
            end,
        } => {
            let partition = encode_partition_key(fbb, partition);
            let start = fbb.create_vector(start);
            let end = fbb.create_vector(end);
            let s = fb::ScanRowRange::create(
                fbb,
                &fb::ScanRowRangeArgs {
                    partition: Some(partition),
                    start: Some(start),
                    end: Some(end),
                },
            );
            (fb::ScanSpec::ScanRowRange, s.as_union_value())
        }
    };
    fb::Query::create(
        fbb,
        &fb::QueryArgs {
            table_id: q.table.0,
            scan_type,
            scan: Some(scan),
        },
    )
}

fn decode_query(q: fb::Query<'_>) -> Result<Query> {
    let scan = match q.scan_type() {
        fb::ScanSpec::ScanPrefix => {
            let s = q
                .scan_as_scan_prefix()
                .ok_or_else(|| invalid("missing ScanPrefix"))?;
            Scan::Prefix {
                namespace: s.namespace_id(),
                prefix: decode_bytes(s.prefix()),
            }
        }
        fb::ScanSpec::ScanRange => {
            let s = q
                .scan_as_scan_range()
                .ok_or_else(|| invalid("missing ScanRange"))?;
            Scan::Range {
                namespace: s.namespace_id(),
                start: decode_bytes(s.start()),
                end: decode_bytes(s.end()),
            }
        }
        fb::ScanSpec::ScanRows => {
            let s = q
                .scan_as_scan_rows()
                .ok_or_else(|| invalid("missing ScanRows"))?;
            Scan::Rows {
                partition: decode_partition_key(
                    s.partition()
                        .ok_or_else(|| invalid("missing ScanRows.partition"))?,
                ),
                prefix: decode_bytes(s.prefix()),
            }
        }
        fb::ScanSpec::ScanRowRange => {
            let s = q
                .scan_as_scan_row_range()
                .ok_or_else(|| invalid("missing ScanRowRange"))?;
            Scan::RowRange {
                partition: decode_partition_key(
                    s.partition()
                        .ok_or_else(|| invalid("missing ScanRowRange.partition"))?,
                ),
                start: decode_bytes(s.start()),
                end: decode_bytes(s.end()),
            }
        }
        _ => return Err(invalid("unknown Query.scan_type")),
    };
    Ok(Query {
        table: TableId(q.table_id()),
        scan,
    })
}

fn encode_local_cursor<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: &LocalCursor,
) -> WIPOffset<fb::LocalCursor<'a>> {
    let instance = encode_uuid(fbb, &c.instance);
    let query = encode_query(fbb, &c.query);
    let resume = fbb.create_vector(&c.resume);
    fb::LocalCursor::create(
        fbb,
        &fb::LocalCursorArgs {
            instance: Some(instance),
            revision: c.revision,
            query: Some(query),
            resume: Some(resume),
            read_time: c.read_time,
        },
    )
}

fn decode_local_cursor(c: fb::LocalCursor<'_>) -> Result<LocalCursor> {
    Ok(LocalCursor {
        instance: decode_uuid(c.instance())?,
        revision: c.revision(),
        query: decode_query(
            c.query()
                .ok_or_else(|| invalid("missing LocalCursor.query"))?,
        )?,
        resume: decode_bytes(c.resume()),
        read_time: c.read_time(),
    })
}

fn encode_cursor<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: &Cursor,
) -> (fb::CursorSpec, WIPOffset<flatbuffers::UnionWIPOffset>) {
    match c {
        Cursor::Local(local) => (
            fb::CursorSpec::LocalCursor,
            encode_local_cursor(fbb, local).as_union_value(),
        ),
        Cursor::Routed {
            assignment,
            query,
            read_time,
            local,
        } => {
            let assignment = encode_assignment(fbb, assignment);
            let query = encode_query(fbb, query);
            let local = local.as_deref().map(|l| encode_local_cursor(fbb, l));
            let routed = fb::RoutedCursor::create(
                fbb,
                &fb::RoutedCursorArgs {
                    assignment: Some(assignment),
                    query: Some(query),
                    read_time: *read_time,
                    local,
                },
            );
            (fb::CursorSpec::RoutedCursor, routed.as_union_value())
        }
    }
}

fn decode_cursor(page: fb::Page<'_>) -> Result<Option<Cursor>> {
    match page.next_type() {
        fb::CursorSpec::NONE => Ok(None),
        fb::CursorSpec::LocalCursor => {
            let c = page
                .next_as_local_cursor()
                .ok_or_else(|| invalid("missing Page.next LocalCursor"))?;
            Ok(Some(Cursor::Local(decode_local_cursor(c)?)))
        }
        fb::CursorSpec::RoutedCursor => {
            let c = page
                .next_as_routed_cursor()
                .ok_or_else(|| invalid("missing Page.next RoutedCursor"))?;
            let assignment = decode_assignment(
                c.assignment()
                    .ok_or_else(|| invalid("missing RoutedCursor.assignment"))?,
            )?;
            let query = decode_query(
                c.query()
                    .ok_or_else(|| invalid("missing RoutedCursor.query"))?,
            )?;
            let local = c
                .local()
                .map(decode_local_cursor)
                .transpose()?
                .map(Box::new);
            Ok(Some(Cursor::Routed {
                assignment,
                query,
                read_time: c.read_time(),
                local,
            }))
        }
        _ => Err(invalid("unknown Page.next_type")),
    }
}

fn encode_error<'a>(fbb: &mut FlatBufferBuilder<'a>, err: &Error) -> WIPOffset<fb::PsError<'a>> {
    let (kind, message, partition_id, conflict_index) = match err {
        Error::Unavailable { .. } => (fb::PsErrorKind::Unavailable, None, 0, 0),
        Error::StaleRoute { .. } => (fb::PsErrorKind::StaleRoute, None, 0, 0),
        Error::Deadline { .. } => (fb::PsErrorKind::Deadline, None, 0, 0),
        Error::Overloaded { .. } => (fb::PsErrorKind::Overloaded, None, 0, 0),
        Error::UnknownOutcome { .. } => (fb::PsErrorKind::UnknownOutcome, None, 0, 0),
        Error::Invalid { reason, .. } => (fb::PsErrorKind::Invalid, Some(reason.as_str()), 0, 0),
        Error::WrongPartition { partition, .. } => {
            (fb::PsErrorKind::WrongPartition, None, partition.0, 0)
        }
        Error::MixedGroups { .. } => (fb::PsErrorKind::MixedGroups, None, 0, 0),
        Error::Conflict { index, .. } => (fb::PsErrorKind::Conflict, None, 0, *index as u64),
        Error::RequestMismatch { .. } => (fb::PsErrorKind::RequestMismatch, None, 0, 0),
        Error::StaleCursor { .. } => (fb::PsErrorKind::StaleCursor, None, 0, 0),
        Error::Closed { .. } => (fb::PsErrorKind::Closed, None, 0, 0),
        Error::Corrupt { reason, .. } => (fb::PsErrorKind::Corrupt, Some(reason.as_str()), 0, 0),
        Error::Storage { message, .. } => (fb::PsErrorKind::Storage, Some(message.as_str()), 0, 0),
    };
    let message = message.map(|m| fbb.create_string(m));
    fb::PsError::create(
        fbb,
        &fb::PsErrorArgs {
            kind,
            message,
            partition_id,
            conflict_index,
        },
    )
}

fn decode_error(err: fb::PsError<'_>) -> Result<Error> {
    let msg = || err.message().unwrap_or_default().to_owned();
    let out = match err.kind() {
        fb::PsErrorKind::Unavailable => UnavailableSnafu.build(),
        fb::PsErrorKind::StaleRoute => StaleRouteSnafu.build(),
        fb::PsErrorKind::Deadline => DeadlineSnafu.build(),
        fb::PsErrorKind::Overloaded => OverloadedSnafu.build(),
        fb::PsErrorKind::UnknownOutcome => UnknownOutcomeSnafu.build(),
        fb::PsErrorKind::Invalid => InvalidSnafu { reason: msg() }.build(),
        fb::PsErrorKind::WrongPartition => WrongPartitionSnafu {
            partition: crate::PartitionId(err.partition_id()),
        }
        .build(),
        fb::PsErrorKind::MixedGroups => MixedGroupsSnafu.build(),
        fb::PsErrorKind::Conflict => ConflictSnafu {
            index: usize::try_from(err.conflict_index())
                .map_err(|_| invalid("conflict index overflow"))?,
        }
        .build(),
        fb::PsErrorKind::RequestMismatch => RequestMismatchSnafu.build(),
        fb::PsErrorKind::StaleCursor => StaleCursorSnafu.build(),
        fb::PsErrorKind::Closed => ClosedSnafu.build(),
        fb::PsErrorKind::Corrupt => CorruptSnafu { reason: msg() }.build(),
        fb::PsErrorKind::Storage => StorageSnafu { message: msg() }.build(),
        _ => return Err(invalid("unknown PsErrorKind")),
    };
    Ok(out)
}

fn estimate_request_capacity(req: &Request) -> usize {
    let base = 320
        + req
            .assignment
            .range
            .lower
            .as_ref()
            .map_or(0, |k| k.key.len())
        + req
            .assignment
            .range
            .upper
            .as_ref()
            .map_or(0, |k| k.key.len());
    let op_bytes = match &req.op {
        Operation::Get(k) => 64 + k.partition.key.len() + k.row.len(),
        Operation::MultiGet { keys, .. } => keys
            .iter()
            .map(|k| 64 + k.partition.key.len() + k.row.len())
            .sum(),
        Operation::Write { ops, .. } => ops
            .iter()
            .map(|m| {
                96 + m.key.partition.key.len() + m.key.row.len() + m.value().map_or(0, Bytes::len)
            })
            .sum(),
        Operation::Scan { .. } => 256,
    };
    // Include >= 128 bytes of leading headroom so the 36-byte `[len][hmac]` frame header
    // fits in-place ahead of `head` with zero reallocation or copy.
    base + op_bytes + 128
}

pub fn encode_request_collapsed(req: &Request) -> (Vec<u8>, usize) {
    let mut fbb = FlatBufferBuilder::with_capacity(estimate_request_capacity(req));
    let exchange = encode_uuid(&mut fbb, &req.exchange);
    let assignment = encode_assignment(&mut fbb, &req.assignment);
    let (op_type, op) = match &req.op {
        Operation::Get(key) => {
            let key = encode_key(&mut fbb, key);
            let op = fb::OpGet::create(&mut fbb, &fb::OpGetArgs { key: Some(key) });
            (fb::PsOp::OpGet, op.as_union_value())
        }
        Operation::MultiGet { keys, read_time } => {
            let key_offsets: Vec<_> = keys.iter().map(|k| encode_key(&mut fbb, k)).collect();
            let keys = fbb.create_vector(&key_offsets);
            let op = fb::OpMultiGet::create(
                &mut fbb,
                &fb::OpMultiGetArgs {
                    keys: Some(keys),
                    read_time: *read_time,
                },
            );
            (fb::PsOp::OpMultiGet, op.as_union_value())
        }
        Operation::Write { id, ops } => {
            let id = encode_uuid(&mut fbb, id);
            let mut_offsets: Vec<_> = ops.iter().map(|m| encode_mutation(&mut fbb, m)).collect();
            let ops = fbb.create_vector(&mut_offsets);
            let op = fb::OpWrite::create(
                &mut fbb,
                &fb::OpWriteArgs {
                    id: Some(id),
                    ops: Some(ops),
                },
            );
            (fb::PsOp::OpWrite, op.as_union_value())
        }
        Operation::Scan {
            query,
            limit,
            cursor,
            read_time,
        } => {
            let query = encode_query(&mut fbb, query);
            let limit = fb::PageLimit::create(
                &mut fbb,
                &fb::PageLimitArgs {
                    items: limit.items as u64,
                    bytes: limit.bytes as u64,
                },
            );
            let cursor = cursor.as_deref().map(|c| encode_local_cursor(&mut fbb, c));
            let op = fb::OpScan::create(
                &mut fbb,
                &fb::OpScanArgs {
                    query: Some(query),
                    limit: Some(limit),
                    cursor,
                    read_time: *read_time,
                },
            );
            (fb::PsOp::OpScan, op.as_union_value())
        }
    };
    let root = fb::PsRequest::create(
        &mut fbb,
        &fb::PsRequestArgs {
            exchange: Some(exchange),
            assignment: Some(assignment),
            deadline_ms: req.deadline_ms,
            op_type,
            op: Some(op),
        },
    );
    fbb.finish(root, Some("LPKV"));
    fbb.collapse()
}

pub fn encode_request(req: &Request) -> Vec<u8> {
    let (buf, head) = encode_request_collapsed(req);
    buf[head..].to_vec()
}

pub fn decode_request(buf: &[u8]) -> Result<Request> {
    decode_request_inner(buf, None)
}

pub fn decode_request_bytes(buf: Bytes) -> Result<Request> {
    decode_request_inner(&buf, Some(&buf))
}

fn decode_request_inner(buf: &[u8], backing: Option<&Bytes>) -> Result<Request> {
    let req = flatbuffers::root::<fb::PsRequest<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PsRequest"))?;
    let exchange = decode_uuid(req.exchange())?;
    let assignment = decode_assignment(
        req.assignment()
            .ok_or_else(|| invalid("missing PsRequest.assignment"))?,
    )?;
    let op = match req.op_type() {
        fb::PsOp::OpGet => {
            let op = req.op_as_op_get().ok_or_else(|| invalid("missing OpGet"))?;
            Operation::Get(decode_key(
                op.key().ok_or_else(|| invalid("missing OpGet.key"))?,
            )?)
        }
        fb::PsOp::OpMultiGet => {
            let op = req
                .op_as_op_multi_get()
                .ok_or_else(|| invalid("missing OpMultiGet"))?;
            let keys = op
                .keys()
                .map(|vec| vec.iter().map(decode_key).collect::<Result<Vec<_>>>())
                .transpose()?
                .unwrap_or_default();
            Operation::MultiGet {
                keys,
                read_time: op.read_time(),
            }
        }
        fb::PsOp::OpWrite => {
            let op = req
                .op_as_op_write()
                .ok_or_else(|| invalid("missing OpWrite"))?;
            let id = decode_uuid(op.id())?;
            let ops = op
                .ops()
                .map(|vec| {
                    vec.iter()
                        .map(|m| decode_mutation(m, backing))
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            Operation::Write { id, ops }
        }
        fb::PsOp::OpScan => {
            let op = req
                .op_as_op_scan()
                .ok_or_else(|| invalid("missing OpScan"))?;
            let query = decode_query(op.query().ok_or_else(|| invalid("missing OpScan.query"))?)?;
            let raw_limit = op.limit().ok_or_else(|| invalid("missing OpScan.limit"))?;
            let limit = PageLimit {
                items: usize::try_from(raw_limit.items())
                    .map_err(|_| invalid("PageLimit.items overflow"))?,
                bytes: usize::try_from(raw_limit.bytes())
                    .map_err(|_| invalid("PageLimit.bytes overflow"))?,
            };
            let cursor = op
                .cursor()
                .map(decode_local_cursor)
                .transpose()?
                .map(Box::new);
            Operation::Scan {
                query,
                limit,
                cursor,
                read_time: op.read_time(),
            }
        }
        _ => return Err(invalid("unknown PsRequest.op_type")),
    };
    Ok(Request {
        exchange,
        assignment,
        deadline_ms: req.deadline_ms(),
        op,
    })
}

fn estimate_reply_capacity(reply: &Reply) -> usize {
    let body = match &reply.result {
        Ok(Response::Record(Some(r))) => 160 + r.value.len(),
        Ok(Response::Record(None)) | Ok(Response::Revision(_)) => 160,
        Ok(Response::Records(recs)) => {
            160 + recs
                .iter()
                .map(|o| 64 + o.as_ref().map_or(0, |r| r.value.len()))
                .sum::<usize>()
        }
        Ok(Response::Page(page)) => {
            256 + page
                .rows
                .iter()
                .map(|(k, r)| 96 + k.partition.key.len() + k.row.len() + r.value.len())
                .sum::<usize>()
        }
        Err(_) => 256,
    };
    body + 128
}

pub fn encode_reply_collapsed(reply: &Reply) -> (Vec<u8>, usize) {
    let mut fbb = FlatBufferBuilder::with_capacity(estimate_reply_capacity(reply));
    let exchange = encode_uuid(&mut fbb, &reply.exchange);
    let (ok, response_type, response, error) = match &reply.result {
        Ok(resp) => {
            let (rt, r) = match resp {
                Response::Record(rec) => {
                    let record = rec.as_ref().map(|r| encode_record(&mut fbb, r));
                    let resp = fb::RespRecord::create(
                        &mut fbb,
                        &fb::RespRecordArgs {
                            present: rec.is_some(),
                            record,
                        },
                    );
                    (fb::PsResponse::RespRecord, resp.as_union_value())
                }
                Response::Records(recs) => {
                    let offsets: Vec<_> = recs
                        .iter()
                        .map(|opt| {
                            let record = opt.as_ref().map(|r| encode_record(&mut fbb, r));
                            fb::OptionalRecord::create(
                                &mut fbb,
                                &fb::OptionalRecordArgs {
                                    present: opt.is_some(),
                                    record,
                                },
                            )
                        })
                        .collect();
                    let records = fbb.create_vector(&offsets);
                    let resp = fb::RespRecords::create(
                        &mut fbb,
                        &fb::RespRecordsArgs {
                            records: Some(records),
                        },
                    );
                    (fb::PsResponse::RespRecords, resp.as_union_value())
                }
                Response::Revision(revision) => {
                    let resp = fb::RespRevision::create(
                        &mut fbb,
                        &fb::RespRevisionArgs {
                            revision: *revision,
                        },
                    );
                    (fb::PsResponse::RespRevision, resp.as_union_value())
                }
                Response::Page(page) => {
                    let row_offsets: Vec<_> = page
                        .rows
                        .iter()
                        .map(|(k, r)| {
                            let key = encode_key(&mut fbb, k);
                            let record = encode_record(&mut fbb, r);
                            fb::KeyRecord::create(
                                &mut fbb,
                                &fb::KeyRecordArgs {
                                    key: Some(key),
                                    record: Some(record),
                                },
                            )
                        })
                        .collect();
                    let rows = fbb.create_vector(&row_offsets);
                    let (next_type, next) = match &page.next {
                        Some(c) => {
                            let (t, v) = encode_cursor(&mut fbb, c);
                            (t, Some(v))
                        }
                        None => (fb::CursorSpec::NONE, None),
                    };
                    let fb_page = fb::Page::create(
                        &mut fbb,
                        &fb::PageArgs {
                            rows: Some(rows),
                            next_type,
                            next,
                        },
                    );
                    let resp = fb::RespPage::create(
                        &mut fbb,
                        &fb::RespPageArgs {
                            page: Some(fb_page),
                        },
                    );
                    (fb::PsResponse::RespPage, resp.as_union_value())
                }
            };
            (true, rt, Some(r), None)
        }
        Err(err) => {
            let err = encode_error(&mut fbb, err);
            (false, fb::PsResponse::NONE, None, Some(err))
        }
    };
    let root = fb::PsReply::create(
        &mut fbb,
        &fb::PsReplyArgs {
            exchange: Some(exchange),
            ok,
            response_type,
            response,
            error,
        },
    );
    fbb.finish(root, Some("LPKV"));
    fbb.collapse()
}

pub fn encode_reply(reply: &Reply) -> Vec<u8> {
    let (buf, head) = encode_reply_collapsed(reply);
    buf[head..].to_vec()
}

pub fn decode_reply(buf: &[u8]) -> Result<Reply> {
    decode_reply_inner(buf, None)
}

pub fn decode_reply_bytes(buf: Bytes) -> Result<Reply> {
    decode_reply_inner(&buf, Some(&buf))
}

fn decode_reply_inner(buf: &[u8], backing: Option<&Bytes>) -> Result<Reply> {
    let reply = flatbuffers::root::<fb::PsReply<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PsReply"))?;
    let exchange = decode_uuid(reply.exchange())?;
    let result = if reply.ok() {
        let resp = match reply.response_type() {
            fb::PsResponse::RespRecord => {
                let r = reply
                    .response_as_resp_record()
                    .ok_or_else(|| invalid("missing RespRecord"))?;
                let rec = if r.present() {
                    Some(decode_record(
                        r.record()
                            .ok_or_else(|| invalid("missing RespRecord.record"))?,
                        backing,
                    ))
                } else {
                    None
                };
                Response::Record(rec)
            }
            fb::PsResponse::RespRecords => {
                let r = reply
                    .response_as_resp_records()
                    .ok_or_else(|| invalid("missing RespRecords"))?;
                let recs = r
                    .records()
                    .map(|vec| {
                        vec.iter()
                            .map(|opt| {
                                if opt.present() {
                                    Ok(Some(decode_record(
                                        opt.record().ok_or_else(|| {
                                            invalid("missing OptionalRecord.record")
                                        })?,
                                        backing,
                                    )))
                                } else {
                                    Ok(None)
                                }
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                Response::Records(recs)
            }
            fb::PsResponse::RespRevision => {
                let r = reply
                    .response_as_resp_revision()
                    .ok_or_else(|| invalid("missing RespRevision"))?;
                Response::Revision(r.revision())
            }
            fb::PsResponse::RespPage => {
                let r = reply
                    .response_as_resp_page()
                    .ok_or_else(|| invalid("missing RespPage"))?;
                let page = r.page().ok_or_else(|| invalid("missing RespPage.page"))?;
                let rows = page
                    .rows()
                    .map(|vec| {
                        vec.iter()
                            .map(|kr| {
                                let k = decode_key(
                                    kr.key().ok_or_else(|| invalid("missing KeyRecord.key"))?,
                                )?;
                                let rec = decode_record(
                                    kr.record()
                                        .ok_or_else(|| invalid("missing KeyRecord.record"))?,
                                    backing,
                                );
                                Ok((k, rec))
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                let next = decode_cursor(page)?;
                Response::Page(Box::new(Page { rows, next }))
            }
            _ => return Err(invalid("unknown PsReply.response_type")),
        };
        Ok(resp)
    } else {
        let err = decode_error(
            reply
                .error()
                .ok_or_else(|| invalid("missing PsReply.error"))?,
        )?;
        Err(err)
    };
    Ok(Reply { exchange, result })
}
