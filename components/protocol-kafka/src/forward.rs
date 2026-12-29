use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, DescribeGroupsResponse, HeartbeatResponse, JoinGroupResponse, LeaveGroupResponse,
    OffsetCommitResponse, OffsetFetchResponse, RequestHeader, ResponseHeader, SyncGroupResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use log::{debug, warn};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::codec::read_kafka_frame;

/// 4-byte internal preamble sent at the start of broker-to-broker forwarded TCP streams (`KB2-002`).
///
/// MSB is `0xFF` (`> 2 GiB`), so it can never collide with a valid Kafka `frame_len` (`<= 100 MiB`).
/// The receiving broker detects this preamble and disables further forwarding (`allow_forward = false`),
/// strictly capping coordinator forwarding to **1 hop** so ownership disagreements can never loop.
pub const INTERNAL_FORWARD_MAGIC: [u8; 4] = [0xFF, b'L', b'K', b'F'];

const FORWARD_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Result of attempting 1-hop internal coordinator forwarding (`KB2-002`).
pub enum ForwardResult {
    /// Request should be handled locally by this pod (either VIP mode off, hop limit reached,
    /// or this pod is the coordinator owner).
    HandleLocal,
    /// Successfully forwarded to the rendezvous coordinator owner; carries the exact pre-framed
    /// Kafka response (`[len: u32 BE][header][body]`) and its decoded Kafka error code for metrics.
    Forwarded { framed: Bytes, error_code: i16 },
    /// Forwarding to the remote owner failed (connect/IO/timeout); caller should return
    /// `NOT_COORDINATOR` rather than dropping the client's TCP connection.
    ForwardFailed,
}

/// If `advertise_vip` mode is enabled, `allow_forward` is true (hop 0), and this pod is NOT
/// the rendezvous coordinator for `group_id`, transparently forward the raw Kafka request frame
/// to the owning pod over the internal pod network using `io_timeout`.
/// Parameters for 1-hop raw group-coordinator request forwarding.
#[derive(Clone, Copy)]
pub struct GroupForwardRequest<'a> {
    pub api_key: ApiKey,
    pub api_version: i16,
    pub resp_hdr_ver: i16,
    pub group_id: &'a str,
    pub raw_request: &'a Bytes,
    pub io_timeout: Duration,
    pub allow_forward: bool,
}

/// Target metadata for a 1-hop typed sub-request forwarded to a peer broker.
#[derive(Clone, Copy)]
pub struct ForwardSubRequestTarget<'a> {
    pub target_addr: &'a str,
    pub api_key: ApiKey,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: &'a str,
    pub max_frame_bytes: usize,
    pub io_timeout: Duration,
}

pub async fn maybe_forward_group_request(
    ctx: &Arc<BrokerContext>,
    req: GroupForwardRequest<'_>,
) -> ForwardResult {
    let GroupForwardRequest {
        api_key,
        api_version,
        resp_hdr_ver,
        group_id,
        raw_request,
        io_timeout,
        allow_forward,
    } = req;
    if !allow_forward || ctx.config.advertise_vip.is_none() || group_id.is_empty() {
        return ForwardResult::HandleLocal;
    }
    if ctx.registry.is_local_group_coordinator(group_id) {
        return ForwardResult::HandleLocal;
    }

    // Refresh live broker topology from MySQL before forwarding so both pods agree on ownership.
    let _ = ctx.registry.refresh_now().await;
    if ctx.registry.is_local_group_coordinator(group_id) {
        return ForwardResult::HandleLocal;
    }

    let owner = ctx.registry.owner_for_group(group_id);
    let local = ctx.registry.local();
    if owner.broker_id == local.broker_id && owner.incarnation_id == local.incarnation_id {
        return ForwardResult::HandleLocal;
    }

    let target_addr = format!("{}:{}", owner.host, owner.kafka_port);
    debug!(
        "broker={} forwarding {:?} group='{}' to coordinator broker={} at {} (timeout={:?})",
        local.broker_id, api_key, group_id, owner.broker_id, target_addr, io_timeout
    );

    match forward_raw_kafka_frame(
        &target_addr,
        raw_request,
        ctx.config.max_request_bytes,
        io_timeout,
    )
    .await
    {
        Ok((framed, resp_body)) => {
            let error_code =
                extract_forwarded_error_code(api_key, api_version, resp_hdr_ver, resp_body);
            ForwardResult::Forwarded { framed, error_code }
        }
        Err(e) => {
            warn!(
                "broker={} forward {:?} group='{}' to {} failed (returning NOT_COORDINATOR): {e}",
                local.broker_id, api_key, group_id, target_addr
            );
            ForwardResult::ForwardFailed
        }
    }
}

/// Forward a typed sub-request over a 1-hop [`INTERNAL_FORWARD_MAGIC`] connection and decode
/// its typed response (used for VIP-mode batched multi-group `OffsetFetch` / `DescribeGroups`, `KBC-006`).
pub async fn forward_typed_sub_request<Req: Encodable, Resp: Decodable>(
    target: ForwardSubRequestTarget<'_>,
    req: &Req,
) -> crate::errors::Result<Resp> {
    let ForwardSubRequestTarget {
        target_addr,
        api_key,
        api_version,
        correlation_id,
        client_id,
        max_frame_bytes,
        io_timeout,
    } = target;
    let req_hdr_ver = api_key.request_header_version(api_version);
    let resp_hdr_ver = api_key.response_header_version(api_version);

    let hdr = RequestHeader::default()
        .with_request_api_key(api_key as i16)
        .with_request_api_version(api_version)
        .with_correlation_id(correlation_id)
        .with_client_id(if client_id.is_empty() {
            None
        } else {
            Some(StrBytes::from_string(client_id.to_string()))
        });

    let mut raw = BytesMut::with_capacity(128);
    hdr.encode(&mut raw, req_hdr_ver)
        .map_err(crate::errors::wire_codec_error)?;
    req.encode(&mut raw, api_version)
        .map_err(crate::errors::wire_codec_error)?;
    let raw_bytes = raw.freeze();

    let (_, mut resp_body) =
        forward_raw_kafka_frame(target_addr, &raw_bytes, max_frame_bytes, io_timeout).await?;
    let _resp_hdr = ResponseHeader::decode(&mut resp_body, resp_hdr_ver)
        .map_err(crate::errors::wire_codec_error)?;
    Resp::decode(&mut resp_body, api_version).map_err(crate::errors::wire_codec_error)
}

async fn forward_raw_kafka_frame(
    target_addr: &str,
    raw_request: &Bytes,
    max_frame_bytes: usize,
    io_timeout: Duration,
) -> crate::errors::Result<(Bytes, Bytes)> {
    let mut stream = tokio::time::timeout(FORWARD_CONNECT_TIMEOUT, TcpStream::connect(target_addr))
        .await
        .map_err(|_| {
            crate::errors::ForwardTimeoutSnafu {
                target_addr: target_addr.to_owned(),
                op: "connect",
            }
            .build()
        })??;
    let _ = stream.set_nodelay(true);

    let mut wire = BytesMut::with_capacity(8 + raw_request.len());
    wire.extend_from_slice(&INTERNAL_FORWARD_MAGIC);
    wire.put_u32(raw_request.len() as u32);
    wire.extend_from_slice(raw_request);

    tokio::time::timeout(io_timeout, async {
        stream.write_all(&wire).await?;
        stream.flush().await?;
        let resp_body = read_kafka_frame(&mut stream, max_frame_bytes)
            .await?
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "coordinator peer closed connection before replying",
                )
            })?;
        let mut framed = BytesMut::with_capacity(4 + resp_body.len());
        framed.put_u32(resp_body.len() as u32);
        framed.extend_from_slice(&resp_body);
        Ok::<(Bytes, Bytes), std::io::Error>((framed.freeze(), resp_body))
    })
    .await
    .map_err(|_| {
        crate::errors::ForwardTimeoutSnafu {
            target_addr: target_addr.to_owned(),
            op: "I/O",
        }
        .build()
    })?
    .map_err(Into::into)
}

/// Extract the Kafka protocol error code from a forwarded response body for accurate
/// per-API metrics accounting (`KB2-002`).
fn extract_forwarded_error_code(
    api_key: ApiKey,
    api_version: i16,
    resp_hdr_ver: i16,
    mut body: Bytes,
) -> i16 {
    if ResponseHeader::decode(&mut body, resp_hdr_ver).is_err() {
        return crate::error_codes::UNKNOWN_SERVER_ERROR;
    }
    match api_key {
        ApiKey::JoinGroup => JoinGroupResponse::decode(&mut body, api_version)
            .map(|r| r.error_code)
            .unwrap_or(0),
        ApiKey::SyncGroup => SyncGroupResponse::decode(&mut body, api_version)
            .map(|r| r.error_code)
            .unwrap_or(0),
        ApiKey::Heartbeat => HeartbeatResponse::decode(&mut body, api_version)
            .map(|r| r.error_code)
            .unwrap_or(0),
        ApiKey::LeaveGroup => LeaveGroupResponse::decode(&mut body, api_version)
            .map(|r| r.error_code)
            .unwrap_or(0),
        ApiKey::OffsetCommit => OffsetCommitResponse::decode(&mut body, api_version)
            .map(|r| {
                r.topics
                    .iter()
                    .flat_map(|t| t.partitions.iter())
                    .map(|p| p.error_code)
                    .find(|&c| c != 0)
                    .unwrap_or(0)
            })
            .unwrap_or(0),
        ApiKey::OffsetFetch => OffsetFetchResponse::decode(&mut body, api_version)
            .map(|r| {
                if api_version >= 8 {
                    r.groups
                        .iter()
                        .map(|g| g.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0)
                } else {
                    r.error_code
                }
            })
            .unwrap_or(0),
        ApiKey::DescribeGroups => DescribeGroupsResponse::decode(&mut body, api_version)
            .map(|r| {
                r.groups
                    .iter()
                    .map(|g| g.error_code)
                    .find(|&c| c != 0)
                    .unwrap_or(0)
            })
            .unwrap_or(0),
        _ => 0,
    }
}
