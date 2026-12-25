//! SQL decides whether a Will must fire. Once detached as Ready, only the immutable Will
//! ID and its KV progress matter; the session may already be gone or belong to a new owner.
//!
//! Routing is at least once: losing the reply or the checkpoint after a successful append
//! can duplicate delivery. After the Routed checkpoint, retries only reconcile retained
//! state and cleanup. Neither a SQL wake-up nor a KV operation receipt is a claim.

mod recovery;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::errors::{BrokerError, InternalSnafu};
use broker_core::publish::MqttPublishInput;
use broker_core::record_batch::MqttRecordMetadata;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::retained::{ApplyIntentOutcome, RetainedStore};
use crate::store::MqttStateStore;
use crate::will_store::{WillBody, WillClaim, WillPair, WillProgress, WillStep, WillStore};
use crate::will_work::{WillWork, WorkState};

const CLAIM_MS: u64 = 5_000;
const RENEW_BEFORE_MS: u64 = 3_000;
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(60);

pub struct WillCoordinator {
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    retained: Arc<RetainedStore>,
    wills: Arc<WillStore>,
    recovery: recovery::Recovery,
    #[cfg(any(test, feature = "fault-injection"))]
    faults: faults::Interruptions,
}

impl WillCoordinator {
    pub fn new(
        ctx: Arc<BrokerContext>,
        store: MqttStateStore,
        retained: Arc<RetainedStore>,
        wills: Arc<WillStore>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            store,
            retained,
            wills,
            recovery: recovery::Recovery::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            faults: faults::Interruptions::default(),
        })
    }

    /// All fast paths and recovery scans submit the same hint. A stale hint is harmless.
    pub async fn dispatch(&self, client_id: &str, will_id: Uuid) -> Result<(), BrokerError> {
        timeout(DISPATCH_TIMEOUT, self.dispatch_ready(client_id, will_id))
            .await
            .map_err(|_| failure("dispatch timed out"))?
    }

    async fn dispatch_ready(&self, client_id: &str, will_id: Uuid) -> Result<(), BrokerError> {
        let Some(work) = self.store.load_will_work(will_id).await? else {
            return Ok(());
        };
        if work.state != WorkState::Ready || work.client_id != client_id {
            return Ok(());
        }

        let pair = match self.wills.load(client_id, will_id).await {
            Ok(Some(pair)) => pair,
            result => {
                // A different claimant may already have finished and cleaned up, including
                // between the two reads of a multi-get. Don't alarm on a stale hint.
                if !self
                    .store
                    .load_will_work(will_id)
                    .await?
                    .is_some_and(|row| row.state == WorkState::Ready)
                {
                    return Ok(());
                }
                if !matches!(result, Err(BrokerError::Partition { .. })) {
                    self.ctx
                        .metrics
                        .mqtt_will_missing_bodies_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                return Err(result
                    .err()
                    .unwrap_or_else(|| failure("missing KV rows for Ready Will")));
            }
        };

        if pair.progress.step != WillStep::Done {
            let now = self.store.will_now_ms().await?;
            let Some(claim) = acquire(pair.progress, now) else {
                self.ctx
                    .metrics
                    .mqtt_will_claim_conflicts_total
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(());
            };
            let mut attempt = Attempt {
                coord: self,
                work: &work,
                token: claim.token,
                pair,
            };
            let claimed = WillProgress {
                claim: Some(claim),
                ..attempt.pair.progress
            };
            if !attempt.cas(claimed).await? {
                self.ctx
                    .metrics
                    .mqtt_will_claim_conflicts_total
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            attempt.run().await?;
        }

        #[cfg(any(test, feature = "fault-injection"))]
        faults::check(&self.faults.before_cleanup, "interrupted after Done")?;

        // A concurrent reschedule can change work_version without changing the obligation.
        // Recheck on conflict; another scan will finish a persistently contended Done row.
        let mut current = work;
        for _ in 0..2 {
            if self.store.finish_will(&current).await? {
                self.ctx
                    .metrics
                    .mqtt_wills_fired_total
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            let Some(row) = self.store.load_will_work(will_id).await? else {
                return Ok(());
            };
            if row.state != WorkState::Ready {
                return Ok(());
            }
            current = row;
        }
        Err(failure("Ready work changed during completion"))
    }
}

fn acquire(progress: WillProgress, now: u64) -> Option<WillClaim> {
    if progress.step == WillStep::Done || progress.claim.is_some_and(|c| c.until_ms > now) {
        return None;
    }
    Some(WillClaim {
        token: Uuid::new_v4(),
        until_ms: now.saturating_add(CLAIM_MS),
    })
}

fn remaining(progress: WillProgress, token: Uuid, now: u64) -> Result<u64, BrokerError> {
    match progress.claim {
        Some(c) if c.token == token && c.until_ms > now => Ok(c.until_ms - now),
        _ => Err(failure("claim lost or expired")),
    }
}

fn publish_metadata(body: &WillBody, publish_ms: u64) -> MqttRecordMetadata {
    let mut metadata = body.metadata.clone();
    metadata.expiry_at_ms = body
        .message_expiry_secs
        .map(|secs| publish_ms.saturating_add(u64::from(secs) * 1_000));
    metadata
}

/// One owner serializes renewal and step writes on the same revision. Dropping the attempt
/// (including cancellation during shutdown) also drops the renewal loop.
struct Attempt<'a> {
    coord: &'a WillCoordinator,
    work: &'a WillWork,
    token: Uuid,
    pair: WillPair,
}

impl Attempt<'_> {
    async fn cas(&mut self, next: WillProgress) -> Result<bool, BrokerError> {
        let Some(revision) = self
            .coord
            .wills
            .cas_progress(&self.work.client_id, self.work.will_id, &self.pair, next)
            .await?
        else {
            return Ok(false);
        };
        self.pair.progress = next;
        self.pair.progress_revision = revision;
        Ok(true)
    }

    async fn checkpoint(&mut self, next: WillProgress) -> Result<(), BrokerError> {
        let now = self.coord.store.will_now_ms().await?;
        remaining(self.pair.progress, self.token, now)?;
        if !self.cas(next).await? {
            self.coord
                .ctx
                .metrics
                .mqtt_will_claim_conflicts_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(failure("checkpoint superseded"));
        }
        Ok(())
    }

    /// Even a successful replay of a write receipt only proves ownership in the past.
    /// Verify the current revision and database time before starting either side effect.
    async fn check_owner(&self) -> Result<u64, BrokerError> {
        let current = self
            .coord
            .wills
            .load(&self.work.client_id, self.work.will_id)
            .await?;
        let Some(current) = current else {
            return Err(failure("claimed KV rows disappeared"));
        };
        if current.progress_revision != self.pair.progress_revision
            || current.body_revision != self.pair.body_revision
            || current.progress != self.pair.progress
        {
            return Err(failure("claim superseded"));
        }
        remaining(
            current.progress,
            self.token,
            self.coord.store.will_now_ms().await?,
        )
    }

    async fn renew(&mut self) -> Result<u64, BrokerError> {
        let now = self.coord.store.will_now_ms().await?;
        remaining(self.pair.progress, self.token, now)?;
        let next = WillProgress {
            claim: Some(WillClaim {
                token: self.token,
                until_ms: now.saturating_add(CLAIM_MS),
            }),
            ..self.pair.progress
        };
        if !self.cas(next).await? {
            return Err(failure("renewal superseded"));
        }
        self.check_owner().await
    }

    async fn while_claimed<T>(
        &mut self,
        action: impl Future<Output = Result<T, BrokerError>>,
    ) -> Result<T, BrokerError> {
        let mut left = self.check_owner().await?;
        tokio::pin!(action);
        loop {
            // Renew *before* the first poll too if an earlier KV round trip took most
            // of the lease. On an uncertain renewal stop polling the in-flight request.
            if left > RENEW_BEFORE_MS {
                tokio::select! {
                    biased;
                    _ = sleep(Duration::from_millis(left - RENEW_BEFORE_MS)) => {}
                    result = &mut action => return result,
                }
            }
            left = self.renew().await.inspect_err(|_| {
                self.coord
                    .ctx
                    .metrics
                    .mqtt_will_renewal_losses_total
                    .fetch_add(1, Ordering::Relaxed);
            })?;
        }
    }

    async fn run(&mut self) -> Result<(), BrokerError> {
        let coord = self.coord;
        if self.pair.progress.step == WillStep::Pending {
            let publish_ms = coord.store.will_now_ms().await?;
            let retained = if self.pair.body.metadata.retain {
                let topic = self.pair.body.topic.clone();
                Some(
                    self.while_claimed(coord.retained.prepare_intent(&topic, publish_ms))
                        .await?,
                )
            } else {
                None
            };
            self.checkpoint(WillProgress {
                step: WillStep::Prepared,
                publish_ms: Some(publish_ms),
                retained,
                ..self.pair.progress
            })
            .await?;
            let due = self.work.due_at_ms.unwrap_or(publish_ms);
            coord
                .ctx
                .metrics
                .record_mqtt_will_dispatch_lag(Duration::from_millis(
                    publish_ms.saturating_sub(due),
                ));
        }

        let publish_ms = self
            .pair
            .progress
            .publish_ms
            .ok_or_else(|| failure("missing publish time"))?;
        let metadata = publish_metadata(&self.pair.body, publish_ms);
        if self.pair.progress.step == WillStep::Prepared {
            self.route(&metadata).await.inspect_err(|_| {
                coord
                    .ctx
                    .metrics
                    .mqtt_will_uncertain_routes_total
                    .fetch_add(1, Ordering::Relaxed);
            })?;
            #[cfg(any(test, feature = "fault-injection"))]
            faults::check(
                &coord.faults.after_route,
                "interrupted at durable Routed checkpoint",
            )?;
        } else if metadata.retain {
            coord
                .ctx
                .metrics
                .mqtt_will_retained_replays_total
                .fetch_add(1, Ordering::Relaxed);
            log::info!(
                "resuming Will {} from KV Routed checkpoint at revision {}",
                self.work.will_id,
                self.pair.progress_revision
            );
        }

        if metadata.retain {
            let intent = self
                .pair
                .progress
                .retained
                .ok_or_else(|| failure("missing retained intent"))?;
            let topic = self.pair.body.topic.clone();
            let payload = self.pair.body.payload.clone();
            match self
                .while_claimed(
                    coord
                        .retained
                        .apply_intent(&topic, payload, metadata, &intent),
                )
                .await?
            {
                ApplyIntentOutcome::Applied(_) => {
                    #[cfg(any(test, feature = "fault-injection"))]
                    faults::check(
                        &coord.faults.after_retained,
                        "interrupted after retained commit",
                    )?;
                }
                ApplyIntentOutcome::Superseded => {
                    // Never prepare a fresh intent: the newer publish/deletion must win.
                    coord
                        .ctx
                        .metrics
                        .mqtt_will_retained_conflicts_total
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        self.checkpoint(WillProgress {
            step: WillStep::Done,
            claim: None,
            ..self.pair.progress
        })
        .await
    }

    async fn route(&mut self, metadata: &MqttRecordMetadata) -> Result<(), BrokerError> {
        let input = MqttPublishInput {
            topic: self.pair.body.topic.clone(),
            payload: self.pair.body.payload.clone(),
            meta: metadata.clone(),
        };
        self.while_claimed(self.coord.ctx.publish_router.publish_mqtt(input))
            .await?;
        #[cfg(any(test, feature = "fault-injection"))]
        faults::check(
            &self.coord.faults.before_checkpoint,
            "interrupted before Routed checkpoint",
        )?;
        self.checkpoint(WillProgress {
            step: WillStep::Routed,
            ..self.pair.progress
        })
        .await
    }
}

fn failure(reason: &str) -> BrokerError {
    InternalSnafu {
        message: format!("MQTT Will dispatch: {reason}"),
    }
    .build()
}

#[cfg(any(test, feature = "fault-injection"))]
mod faults {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{BrokerError, WillCoordinator, failure};

    #[derive(Default)]
    pub(super) struct Interruptions {
        pub(super) before_checkpoint: AtomicUsize,
        pub(super) after_route: AtomicUsize,
        pub(super) after_retained: AtomicUsize,
        pub(super) before_cleanup: AtomicUsize,
    }

    pub(super) fn check(counter: &AtomicUsize, reason: &str) -> Result<(), BrokerError> {
        if counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(failure(reason));
        }
        Ok(())
    }

    impl WillCoordinator {
        pub fn arm_fail_before_checkpoint(&self, count: usize) {
            self.faults
                .before_checkpoint
                .store(count, Ordering::Relaxed);
        }

        pub fn arm_fail_after_route(&self, count: usize) {
            self.faults.after_route.store(count, Ordering::Relaxed);
        }

        pub fn arm_fail_after_retained(&self, count: usize) {
            self.faults.after_retained.store(count, Ordering::Relaxed);
        }

        pub fn arm_fail_before_cleanup(&self, count: usize) {
            self.faults.before_cleanup.store(count, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_is_exclusive_until_the_deadline_and_done_is_terminal() {
        let mut progress = WillProgress {
            step: WillStep::Prepared,
            publish_ms: Some(123),
            claim: None,
            retained: None,
        };
        let first = acquire(progress, 123).unwrap();
        progress.claim = Some(first);
        assert!(acquire(progress, first.until_ms - 1).is_none());
        assert_eq!(
            remaining(progress, first.token, first.until_ms - 1).unwrap(),
            1
        );
        assert!(remaining(progress, first.token, first.until_ms).is_err());
        let second = acquire(progress, first.until_ms).unwrap();
        assert_ne!(first.token, second.token);
        progress.claim = Some(second);
        assert!(remaining(progress, first.token, first.until_ms).is_err());
        assert_eq!(
            remaining(progress, second.token, first.until_ms).unwrap(),
            CLAIM_MS
        );
        progress.step = WillStep::Done;
        progress.claim = None;
        assert!(acquire(progress, second.until_ms).is_none());
    }

    #[test]
    fn relative_expiry_is_frozen_without_losing_publisher_or_properties() {
        let mut body = WillBody {
            topic: "a".into(),
            payload: Default::default(),
            metadata: MqttRecordMetadata {
                qos: 2,
                retain: true,
                publisher_client_id: Some("sender".into()),
                user_properties: vec![("k".into(), "1".into()), ("k".into(), "2".into())],
                ..Default::default()
            },
            message_expiry_secs: None,
        };
        assert_eq!(publish_metadata(&body, 42), body.metadata);
        for (secs, expiry) in [
            (0, 42),
            (1, 1042),
            (u32::MAX, u64::from(u32::MAX) * 1000 + 42),
        ] {
            body.message_expiry_secs = Some(secs);
            let mut expected = body.metadata.clone();
            expected.expiry_at_ms = Some(expiry);
            assert_eq!(publish_metadata(&body, 42), expected);
        }
        assert_eq!(
            publish_metadata(&body, u64::MAX - 1).expiry_at_ms,
            Some(u64::MAX)
        );
    }
}
