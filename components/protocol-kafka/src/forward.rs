use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use bytes::{BufMut, Bytes, BytesMut};
use log::debug;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::codec::read_kafka_frame;

/// Timeout for internal pod-to-pod coordinator forwarding (`KB-008`).
const FORWARD_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const FORWARD_IO_TIMEOUT: Duration = Duration::from_secs(30);

/// If `advertise_vip` mode is enabled and this pod is NOT the rendezvous coordinator for
/// `group_id`, transparently forward the raw Kafka request frame to the owning pod over
/// the internal pod network and return its pre-framed Kafka response (`[len: u32 BE][body]`).
///
/// Returns `Ok(None)` when this pod should handle the request locally (either VIP mode is
/// disabled, or this pod is the rendezvous owner after refreshing live brokers).
pub async fn maybe_forward_group_request(
    ctx: &Arc<BrokerContext>,
    group_id: &str,
    raw_request: &Bytes,
) -> anyhow::Result<Option<Bytes>> {
    if ctx.config.advertise_vip.is_none() || group_id.is_empty() {
        return Ok(None);
    }
    if ctx.registry.is_local_group_coordinator(group_id) {
        return Ok(None);
    }

    // Refresh live broker topology from MySQL before forwarding so both pods agree on ownership.
    let _ = ctx.registry.refresh_now().await;
    if ctx.registry.is_local_group_coordinator(group_id) {
        return Ok(None);
    }

    let owner = ctx.registry.owner_for_group(group_id);
    let local = ctx.registry.local();
    if owner.broker_id == local.broker_id && owner.incarnation_id == local.incarnation_id {
        return Ok(None);
    }

    let target_addr = format!("{}:{}", owner.host, owner.kafka_port);
    debug!(
        "broker={} forwarding group='{}' request to coordinator broker={} at {}",
        local.broker_id, group_id, owner.broker_id, target_addr
    );

    let framed =
        forward_raw_kafka_frame(&target_addr, raw_request, ctx.config.max_request_bytes).await?;
    Ok(Some(framed))
}

async fn forward_raw_kafka_frame(
    target_addr: &str,
    raw_request: &Bytes,
    max_frame_bytes: usize,
) -> anyhow::Result<Bytes> {
    let mut stream = tokio::time::timeout(FORWARD_CONNECT_TIMEOUT, TcpStream::connect(target_addr))
        .await
        .map_err(|_| anyhow::anyhow!("connect timeout forwarding to {target_addr}"))??;
    let _ = stream.set_nodelay(true);

    let mut wire = BytesMut::with_capacity(4 + raw_request.len());
    wire.put_u32(raw_request.len() as u32);
    wire.extend_from_slice(raw_request);

    tokio::time::timeout(FORWARD_IO_TIMEOUT, async {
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
        Ok::<Bytes, std::io::Error>(framed.freeze())
    })
    .await
    .map_err(|_| anyhow::anyhow!("I/O timeout forwarding to {target_addr}"))?
    .map_err(Into::into)
}
