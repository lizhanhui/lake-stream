//! Single-hop owner-broker forwarding for queue-scoped SQS actions.
//!
//! Enforces strict outcome separation (`NotSent` / `RejectedBeforeExecution` vs
//! `Completed` / `UnknownOutcome`), propagated deadlines, account + global active
//! and outbound response byte admission on the executing owner, intended queue
//! identity & ownership verification, and zero-allocation large-send cutoffs.

use std::sync::Arc;
use std::time::Duration;

use broker_core::sqs_peer::{PeerCallOutcome, SqsRpcReply};
use broker_kv::TableId;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::timeout;
use uuid::Uuid;

use crate::dispatch::{ADMISSION, number};
use crate::{Error, Result, SqsContext, attributes, now_ms, server};

#[derive(Serialize, Deserialize)]
pub(crate) struct ForwardedRequest {
    pub(crate) account: String,
    pub(crate) principal: String,
    pub(crate) queue_name: String,
    pub(crate) expected_queue_id: Uuid,
    pub(crate) expected_generation: u64,
    pub(crate) action: String,
    pub(crate) xml: bool,
    pub(crate) input: Value,
    pub(crate) expires_at_ms: u64,
}

#[derive(Serialize, Deserialize)]
enum ForwardedResponse {
    Ok(Value),
    Err(Error),
    /// Peer declined execution BEFORE mutating state (empty long-poll needing local park).
    FallbackLocal,
}

enum ForwardedExec {
    RejectedBeforeExec,
    FallbackLocal,
    Done(Result<Value>),
}

/// Skip owner-broker forwarding for large send payloads (`> 64 KiB`) so bulk
/// bandwidth-bound workloads avoid cloning, serializing, and paying an extra
/// broker-to-broker NIC copy while small/metadata-bound batches enjoy owner affinity.
const MAX_FORWARD_SEND_BYTES: usize = 64 * 1024;
/// Worst-case per-message SQS body size (256 KiB) used to verify ingress response headroom
/// before forwarding a `ReceiveMessage` to a peer owner broker.
const RECEIVE_HEADROOM_PER_MSG_BYTES: usize = 256 * 1024;
/// Shared end-to-end deadline budget propagated to peer owner brokers.
const FORWARD_DEADLINE_MS: u64 = 25_000;

pub(crate) fn is_forwardable_action(action: &str) -> bool {
    matches!(
        action,
        "SendMessage"
            | "SendMessageBatch"
            | "ReceiveMessage"
            | "DeleteMessage"
            | "DeleteMessageBatch"
            | "ChangeMessageVisibility"
            | "ChangeMessageVisibilityBatch"
    )
}

/// Zero-allocation early size estimator for send requests (runs BEFORE `input.clone()`
/// or JSON serialization so oversized bulk sends never pay unnecessary copy costs).
pub(crate) fn estimate_send_bytes(action: &str, input: &Value) -> usize {
    fn entry_len(v: &Value) -> usize {
        let body = v
            .get("MessageBody")
            .and_then(Value::as_str)
            .map_or(0, str::len);
        let attrs = v
            .get("MessageAttributes")
            .and_then(Value::as_object)
            .map_or(0, |m| {
                m.iter()
                    .map(|(k, val)| {
                        k.len()
                            + val
                                .get("StringValue")
                                .and_then(Value::as_str)
                                .map_or(0, str::len)
                            + val
                                .get("BinaryValue")
                                .and_then(Value::as_str)
                                .map_or(0, str::len)
                    })
                    .sum()
            });
        body + attrs
    }
    match action {
        "SendMessage" => entry_len(input),
        "SendMessageBatch" => input
            .get("Entries")
            .and_then(Value::as_array)
            .map_or(0, |arr| arr.iter().map(entry_len).sum()),
        _ => 0,
    }
}

/// Translate a `PeerCallOutcome` into either a terminal forwarded result (`Some(...)`)
/// or a guaranteed-safe local fallback (`None`).
fn interpret_peer_outcome(outcome: PeerCallOutcome) -> (Option<Result<Value>>, bool) {
    match outcome {
        PeerCallOutcome::NotSent => (None, false),
        PeerCallOutcome::RejectedBeforeExecution => (None, true),
        PeerCallOutcome::Completed(resp_bytes) => {
            match serde_json::from_slice::<ForwardedResponse>(&resp_bytes) {
                Ok(ForwardedResponse::Ok(val)) => (Some(Ok(val)), false),
                Ok(ForwardedResponse::Err(err)) => (Some(Err(err)), false),
                Ok(ForwardedResponse::FallbackLocal) => (None, false),
                // Never fall back locally on an undecodable reply after peer execution.
                Err(_) => (Some(Err(Error::ServiceUnavailable)), false),
            }
        }
        // Reply lost or timed out after TCP dispatch: ambiguous outcome MUST NOT fall back locally.
        PeerCallOutcome::UnknownOutcome => (Some(Err(Error::ServiceUnavailable)), false),
    }
}

fn encode_reply(resp: ForwardedResponse) -> SqsRpcReply {
    match serde_json::to_vec(&resp) {
        Ok(bytes) => SqsRpcReply::Completed(Bytes::from(bytes)),
        Err(_) => SqsRpcReply::Completed(Bytes::new()),
    }
}

impl SqsContext {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn try_forward_to_owner(
        &self,
        account: &str,
        principal: &str,
        queue_name: &str,
        action: &str,
        xml: bool,
        input: &Value,
        expires_at_ms: u64,
    ) -> Option<Result<Value>> {
        if !self.config.enable_owner_affinity {
            return None;
        }
        let peer_rpc = self.peer_rpc.as_ref()?;
        // Early zero-allocation cutoff BEFORE cloning `input` or serializing JSON.
        if matches!(action, "SendMessage" | "SendMessageBatch")
            && estimate_send_bytes(action, input) > MAX_FORWARD_SEND_BYTES
        {
            return None;
        }
        // For ReceiveMessage, ensure ingress has outbound response headroom BEFORE forwarding
        // so we never commit leases on the owner only to reject buffering the HTTP reply here.
        if action == "ReceiveMessage" {
            let max = input
                .get("MaxNumberOfMessages")
                .and_then(Value::as_u64)
                .unwrap_or(1)
                .clamp(1, 10) as usize;
            if !server::has_outbound_headroom(max * RECEIVE_HEADROOM_PER_MSG_BYTES) {
                return None;
            }
        }
        let (expected_queue_id, expected_generation, pk) =
            self.store.cached_queue_info(account, queue_name)?;
        let owner = self
            .store
            .kv()
            .route_owner(TableId(self.config.table), &pk)?;
        if owner.is_local {
            return None;
        }
        let req = ForwardedRequest {
            account: account.to_owned(),
            principal: principal.to_owned(),
            queue_name: queue_name.to_owned(),
            expected_queue_id,
            expected_generation,
            action: action.to_owned(),
            xml,
            input: input.clone(),
            expires_at_ms,
        };
        let encoded = serde_json::to_vec(&req).ok()?;
        if matches!(action, "SendMessage" | "SendMessageBatch")
            && encoded.len() > MAX_FORWARD_SEND_BYTES
        {
            return None;
        }
        let deadline_ms = now_ms()
            .saturating_add(FORWARD_DEADLINE_MS)
            .min(expires_at_ms);
        let outcome = peer_rpc
            .call_owner(&owner.endpoint, Bytes::from(encoded), deadline_ms)
            .await;
        let (res, evict_cache) = interpret_peer_outcome(outcome);
        if evict_cache {
            self.store.evict_queue_cache(account, queue_name);
        }
        res
    }

    /// Execute an already-authenticated single-hop forwarded SQS request locally on the owner broker.
    pub(crate) async fn handle_forwarded(&self, payload: Bytes, deadline_ms: u64) -> SqsRpcReply {
        if !self.config.enable_owner_affinity || !self.ready() || self.shutdown.is_cancelled() {
            return SqsRpcReply::RejectedBeforeExecution;
        }
        let Ok(req) = serde_json::from_slice::<ForwardedRequest>(&payload) else {
            return SqsRpcReply::RejectedBeforeExecution;
        };
        self.execute_forwarded(req, deadline_ms).await
    }

    async fn execute_forwarded(&self, req: ForwardedRequest, deadline_ms: u64) -> SqsRpcReply {
        let now = now_ms();
        if now >= deadline_ms {
            return SqsRpcReply::RejectedBeforeExecution;
        }
        if now >= req.expires_at_ms {
            return encode_reply(ForwardedResponse::Err(Error::AccessDenied));
        }
        let Some(account_limits) = self.auth.account_limits(&req.account) else {
            return SqsRpcReply::RejectedBeforeExecution;
        };
        // Enforce BOTH account-level and global active storage limits once, on the executing owner.
        let Ok(_acct_permit) = account_limits.active.try_acquire() else {
            return encode_reply(ForwardedResponse::Err(Error::RequestThrottled));
        };
        let Ok(_global_permit) = self.active.try_acquire() else {
            return encode_reply(ForwardedResponse::Err(Error::RequestThrottled));
        };

        let remaining = Duration::from_millis(deadline_ms.saturating_sub(now_ms()).max(1));
        let scope = (self.health.subscribe(), req.expires_at_ms);
        let global_out = Arc::clone(&self.outbound);
        let acct_out = Arc::clone(&account_limits.outbound);

        let run = async {
            // Verify BOTH intended queue identity AND current local range ownership
            // BEFORE performing any mutation.
            let (q, prefetched) = match self.store.resolve_hot(&req.account, &req.queue_name).await
            {
                Ok(v) => v,
                Err(Error::QueueDoesNotExist) => {
                    return ForwardedExec::RejectedBeforeExec;
                }
                Err(e) => return ForwardedExec::Done(Err(e)),
            };
            if q.id() != req.expected_queue_id || q.generation != req.expected_generation {
                return ForwardedExec::RejectedBeforeExec;
            }
            if let Some(owner) = self
                .store
                .kv()
                .route_owner(TableId(self.config.table), q.partition_key())
                && !owner.is_local
            {
                return ForwardedExec::RejectedBeforeExec;
            }

            let res: Result<Option<Value>> = match req.action.as_str() {
                "ReceiveMessage" => {
                    if let Err(e) = attributes::validate_selectors(&req.input, q.fifo()) {
                        Err(e)
                    } else {
                        let max = match number(&req.input, "MaxNumberOfMessages", 1, 10) {
                            Ok(v) => v.unwrap_or(1) as usize,
                            Err(e) => return ForwardedExec::Done(Err(e)),
                        };
                        let wait = match number(&req.input, "WaitTimeSeconds", 0, 20) {
                            Ok(v) => v.unwrap_or(prefetched.guard.value.spec.wait),
                            Err(e) => return ForwardedExec::Done(Err(e)),
                        };
                        let visibility = match number(&req.input, "VisibilityTimeout", 0, 43200) {
                            Ok(v) => v,
                            Err(e) => return ForwardedExec::Done(Err(e)),
                        };
                        match self
                            .store
                            .poll_claim_with_prefetch(
                                &q,
                                Some(prefetched),
                                &req.input,
                                max,
                                visibility,
                                wait == 0,
                                req.xml,
                            )
                            .await
                        {
                            Ok(Some(messages)) if messages.is_empty() => Ok(Some(json!({}))),
                            Ok(Some(messages)) => Ok(Some(json!({"Messages": messages}))),
                            Ok(None) => Ok(None),
                            Err(Error::OverLimit) if wait > 0 => Ok(None),
                            Err(e) => Err(e),
                        }
                    }
                }
                action if action.ends_with("Batch") => self
                    .batch(
                        &q,
                        prefetched,
                        &action[..action.len() - 5],
                        &req.input,
                        &req.principal,
                    )
                    .await
                    .map(Some),
                action => self
                    .message(&q, Some(prefetched), action, &req.input, &req.principal)
                    .await
                    .map(Some),
            };
            match res {
                Ok(Some(val)) => ForwardedExec::Done(Ok(val)),
                Ok(None) => ForwardedExec::FallbackLocal,
                Err(e) => ForwardedExec::Done(Err(e)),
            }
        };

        // Scope both global and account outbound response budgets inside `REQUEST` so
        // `server::reserve_response(budget)?` enforces memory caps BEFORE committing leases.
        let scoped =
            server::scope_forwarded_response(global_out, acct_out, ADMISSION.scope(scope, run));
        match timeout(remaining, scoped).await {
            Ok(ForwardedExec::RejectedBeforeExec) => SqsRpcReply::RejectedBeforeExecution,
            Ok(ForwardedExec::FallbackLocal) => encode_reply(ForwardedResponse::FallbackLocal),
            Ok(ForwardedExec::Done(Ok(val))) => encode_reply(ForwardedResponse::Ok(val)),
            Ok(ForwardedExec::Done(Err(err))) => encode_reply(ForwardedResponse::Err(err)),
            Err(_) => encode_reply(ForwardedResponse::Err(Error::ServiceUnavailable)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimate_send_bytes_catches_large_single_and_batch_payloads_before_serialization() {
        let large_body = "a".repeat(MAX_FORWARD_SEND_BYTES + 1);
        let single = json!({ "QueueUrl": "https://x/1/q", "MessageBody": large_body });
        assert!(estimate_send_bytes("SendMessage", &single) > MAX_FORWARD_SEND_BYTES);

        let batch = json!({
            "QueueUrl": "https://x/1/q",
            "Entries": (0..10).map(|i| json!({"Id": format!("m{i}"), "MessageBody": "b".repeat(8192)})).collect::<Vec<_>>()
        });
        assert!(estimate_send_bytes("SendMessageBatch", &batch) > MAX_FORWARD_SEND_BYTES);

        let small = json!({
            "QueueUrl": "https://x/1/q",
            "Entries": (0..10).map(|i| json!({"Id": format!("m{i}"), "MessageBody": "c".repeat(1024)})).collect::<Vec<_>>()
        });
        assert!(estimate_send_bytes("SendMessageBatch", &small) <= MAX_FORWARD_SEND_BYTES);
    }

    #[test]
    fn interpret_peer_outcome_never_falls_back_on_unknown_or_corrupt_completed_reply() {
        assert_eq!(
            interpret_peer_outcome(PeerCallOutcome::NotSent),
            (None, false)
        );
        assert_eq!(
            interpret_peer_outcome(PeerCallOutcome::RejectedBeforeExecution),
            (None, true)
        );
        assert_eq!(
            interpret_peer_outcome(PeerCallOutcome::UnknownOutcome),
            (Some(Err(Error::ServiceUnavailable)), false)
        );
        // Corrupt reply after execution -> ServiceUnavailable, NOT local fallback.
        assert_eq!(
            interpret_peer_outcome(PeerCallOutcome::Completed(Bytes::from_static(b"not-json"))),
            (Some(Err(Error::ServiceUnavailable)), false)
        );
        let ok_bytes =
            Bytes::from(serde_json::to_vec(&ForwardedResponse::Ok(json!({"ok":1}))).unwrap());
        assert_eq!(
            interpret_peer_outcome(PeerCallOutcome::Completed(ok_bytes)),
            (Some(Ok(json!({"ok": 1}))), false)
        );
    }
}
