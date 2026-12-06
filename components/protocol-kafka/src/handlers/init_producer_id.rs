use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::BrokerContext;
use kafka_protocol::messages::{InitProducerIdRequest, InitProducerIdResponse, ProducerId};
use log::warn;

use crate::error_codes;

/// Handle Kafka `InitProducerIdRequest` (v0..v5).
///
/// Allocates a globally unique, monotonically increasing `producer_id >= 1000` with
/// `producer_epoch = 0` for non-transactional idempotent producers (`transactional_id == None`).
/// Non-null `transactional_id` requests fail fast with `INVALID_REQUEST (42)` because
/// multi-partition Kafka transactions are not enabled.
pub async fn handle_init_producer_id(
    ctx: &Arc<BrokerContext>,
    _api_version: i16,
    req: InitProducerIdRequest,
) -> InitProducerIdResponse {
    ctx.metrics
        .init_producer_id_total
        .fetch_add(1, Ordering::Relaxed);

    if let Some(txn_id) = req.transactional_id {
        warn!(
            "broker={} rejecting transactional InitProducerId transactional_id='{}'",
            ctx.registry.local().broker_id,
            txn_id.0
        );
        return InitProducerIdResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(error_codes::INVALID_REQUEST)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1);
    }

    match ctx.producer_ids.allocate_producer_id().await {
        Ok(pid) => InitProducerIdResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(error_codes::NONE)
            .with_producer_id(ProducerId(pid))
            .with_producer_epoch(0),
        Err(e) => {
            let code = error_codes::broker_error_to_kafka_code(&e);
            warn!(
                "broker={} InitProducerId allocation failed (code={code}): {e}",
                ctx.registry.local().broker_id
            );
            InitProducerIdResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code)
                .with_producer_id(ProducerId(-1))
                .with_producer_epoch(-1)
        }
    }
}
