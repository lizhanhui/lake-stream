//! Background discovery and maintenance for MQTT Wills, session expiry, and generation purge.
//! Neither a discovery scan nor an expiry event grants permission to publish or to delete a Will.
//!
//! Hot-path transitions emit shard-targeted local signals ([`ShardSignal`] bitmasks for `Ready`,
//! `Cleanup`, and `Purge`; [`DeadlineSignal`] earliest-deadline trackers for `Waiting` and session
//! `Expiry`), coalescing bursts into 1 targeted `Scan::Range` RPC per dirty/due shard. Longer
//! periodic fallback sweeps provide crash/failover safety across all 30 shards even when the
//! cluster controller is Kafka-only or redirect-only. Overlap is safe: KV Will decisions fence
//! lifecycle transitions and KV claims fence dispatch.

mod audit;
mod gc;
mod owners;
mod signals;
mod work;

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use log::warn;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{self, MissedTickBehavior};
use uuid::Uuid;

use self::signals::{DeadlineSignal, ShardSignal};
use super::{WillCoordinator, WorkState};
use crate::client_hash::INDEX_SHARD_COUNT;
use crate::store::PendingClose;

const PAGE: u32 = 256;
const TICK: Duration = Duration::from_millis(250);
const WORKERS_PER_STATE: usize = 4;
const ORPHAN_GRACE: Duration = Duration::from_secs(1);
/// Shards swept per periodic fallback tick (30 shards / 6 = 5 ticks per full cycle).
const TIMER_SHARDS_PER_TICK: usize = 6;
/// Concurrent shard scans per background loop on periodic fallback ticks.
const TIMER_SCAN_CONCURRENCY: usize = 2;
/// Burst-coalescing window for event-triggered `Cleanup` sweeps.
const CLEANUP_COALESCE_WINDOW: Duration = Duration::from_millis(25);
/// Burst-coalescing window for event-triggered `Purge` sweeps.
const PURGE_COALESCE_WINDOW: Duration = Duration::from_millis(50);
/// Fast local retry interval in `reconcile_owners` when continuing a multi-page dead owner or
/// recovering from a partial-shard scan error.
const OWNER_FAST_RETRY_DELAY: Duration = Duration::from_millis(500);

type CloseRequest = (PendingClose, oneshot::Sender<bool>);

#[derive(Default)]
pub(super) struct Background {
    closes: OnceLock<mpsc::Sender<CloseRequest>>,
    ready: ShardSignal,
    cleanup: ShardSignal,
    staging: ShardSignal,
    purge: ShardSignal,
    waiting: DeadlineSignal,
    expiry: DeadlineSignal,
    #[cfg(feature = "fault-injection")]
    pub(super) fail_after_cleanup: std::sync::atomic::AtomicUsize,
}

/// Freeze the upper bound during a pass. A rescheduled row must not keep
/// appearing ahead of older failures or prevent wrapping to newly due work.
#[derive(Default, Clone)]
struct WakePage {
    cutoff: u64,
    after: Option<(u64, Uuid)>,
}

#[derive(Default)]
struct OwnerPage {
    after: Option<(i32, u64)>,
    sessions: Option<(u8, Option<String>)>,
}

/// Tick counts at 250 ms resolution. Promotion to controller always starts
/// an immediate pass; busy loops skip missed ticks rather than burst.
#[derive(Clone, Copy)]
struct Cadence {
    primary: u32,
    fallback: u32,
}

impl Cadence {
    /// Periodic crash-recovery fallback for `Ready`, `Waiting`, `Staging`, and `Expiry`:
    /// 1.5 s on controller (full 30-shard cycle in 7.5 s), 2.5 s on non-controller peers
    /// (full 30-shard cycle in 12.5 s even when the controller is Kafka-only or redirect-only).
    const WORK_FALLBACK: Self = Self {
        primary: 6,
        fallback: 10,
    };
    /// Periodic crash-recovery fallback for `Cleanup` and `Purge`:
    /// 2 s on controller (full 30-shard cycle in 10 s), 3 s on non-controller peers (15 s).
    const CLEANUP_FALLBACK: Self = Self {
        primary: 8,
        fallback: 12,
    };
    /// Periodic owner reconciliation fallback (dead brokers also fire immediately via
    /// `BrokerRegistry::subscribe_expired()`): 3 s on controller, 6 s on peers.
    const OWNERS: Self = Self {
        primary: 12,
        fallback: 24,
    };
    const METRICS: Self = Self {
        primary: 40,
        fallback: 240,
    };
    const AUDIT: Self = Self {
        primary: 120,
        fallback: 480,
    };
    const SESSION_AUDIT: Self = Self {
        primary: 240,
        fallback: 960,
    };

    fn due(self, tick: u32, controller: bool, broker_id: i32) -> bool {
        if controller {
            tick.is_multiple_of(self.primary)
        } else {
            tick % self.fallback == broker_id.unsigned_abs() % self.fallback
        }
    }
}

struct Schedule {
    ticker: time::Interval,
    cadence: Cadence,
    tick: u32,
    controller: bool,
}

impl Schedule {
    fn new(cadence: Cadence) -> Self {
        let mut ticker = time::interval(TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            ticker,
            cadence,
            tick: 0,
            controller: false,
        }
    }

    async fn wait(&mut self, coordinator: &WillCoordinator) {
        let registry = &coordinator.ctx.registry;
        loop {
            self.ticker.tick().await;
            let controller = registry.is_controller();
            if controller && !self.controller {
                self.tick = 0;
            }
            self.controller = controller;
            let due = self
                .cadence
                .due(self.tick, controller, registry.local().broker_id);
            self.tick = self.tick.wrapping_add(1);
            if due && registry.is_registered_alive() {
                return;
            }
        }
    }
}

fn retry_delay_ms(retries: u32, id: Uuid) -> u64 {
    // Stable per-job jitter; even a long string of failures must leave a
    // finite wake hint. Never move the MQTT deadline itself.
    let base = 250_u64 << retries.min(4);
    base + (id.as_u128() as u64 % (base / 4))
}

/// Build the rotating fallback slice of `count` shards starting at `*next_shard`, advancing it.
pub(super) fn next_fallback_shards(next_shard: &mut u8, count: usize) -> Vec<u8> {
    let total = INDEX_SHARD_COUNT as usize;
    let take = count.min(total);
    let start = (*next_shard as usize) % total;
    let shards: Vec<u8> = (0..take).map(|i| ((start + i) % total) as u8).collect();
    *next_shard = ((start + take) % total) as u8;
    shards
}

impl WillCoordinator {
    fn serves_wills(&self) -> bool {
        self.ctx.kv.is_some()
            && self
                .ctx
                .config
                .mqtt_server_reference
                .as_deref()
                .is_none_or(str::is_empty)
    }

    pub fn notify_ready(&self, client_id: &str) {
        self.background.ready.mark_client(client_id);
    }

    pub fn notify_cleanup(&self, client_id: &str) {
        self.background.cleanup.mark_client(client_id);
    }

    pub fn notify_purge(&self, client_id: &str) {
        self.background.purge.mark_client(client_id);
    }

    pub fn arm_waiting_will(&self, client_id: &str, due_at_ms: u64) {
        self.background.waiting.arm_client(client_id, due_at_ms);
    }

    pub fn arm_session_expiry(&self, client_id: &str, expires_at_ms: u64) {
        self.background.expiry.arm_client(client_id, expires_at_ms);
    }

    pub(crate) fn record_disconnect_hints(
        &self,
        client_id: &str,
        purge_enqueued: bool,
        cleanup_will: bool,
        waiting_due_at_ms: Option<u64>,
        session_expires_at_ms: Option<u64>,
    ) {
        if purge_enqueued {
            self.notify_purge(client_id);
        }
        if cleanup_will {
            self.notify_cleanup(client_id);
        }
        if let Some(due_ms) = waiting_due_at_ms {
            self.arm_waiting_will(client_id, due_ms);
        }
        if let Some(exp_ms) = session_expires_at_ms {
            self.arm_session_expiry(client_id, exp_ms);
        }
    }

    pub fn spawn_background(
        self: &Arc<Self>,
        shutdown: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        if !self.serves_wills() {
            return Vec::new();
        }
        let (tx, rx) = mpsc::channel(PAGE as usize);
        assert!(
            self.background.closes.set(tx).is_ok(),
            "Will workers already started"
        );
        let mut tasks = vec![
            supervised(shutdown.clone(), self.clone().retry_closes(rx)),
            supervised(shutdown.clone(), self.clone().reconcile_owners()),
            supervised(shutdown.clone(), self.clone().expire_sessions()),
            supervised(shutdown.clone(), self.clone().purge_generations()),
            supervised(shutdown.clone(), self.clone().audit_wills()),
            supervised(shutdown.clone(), self.clone().audit_sessions()),
            supervised(shutdown.clone(), self.clone().sample_backlog()),
        ];
        // Independent budgets: a stalled publish must not prevent timer
        // promotion, session GC, staging expiry or cleanup.
        for state in [
            WorkState::Waiting,
            WorkState::Ready,
            WorkState::Staging,
            WorkState::Cleanup,
        ] {
            tasks.push(supervised(shutdown.clone(), self.clone().sweep_loop(state)));
        }
        tasks
    }
}

/// All discovery operations are restartable; dropping a page also drops its
/// JoinSet. The KV decision and any incomplete KV claim survive shutdown.
fn supervised(
    mut shutdown: watch::Receiver<bool>,
    task: impl Future<Output = ()> + Send + 'static,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|done| *done) => {}
            _ = task => {}
        }
    })
}

async fn join_worker(workers: &mut JoinSet<()>) {
    if let Some(Err(e)) = workers.join_next().await {
        warn!("MQTT Will worker stopped; will rescan: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serving_brokers_make_progress_without_an_mqtt_controller() {
        // Broker 1 is Kafka-only or redirect-only; neither 2 nor 3 receives
        // controller status, but each still gets an independent bounded turn.
        for (cadence, period) in [
            (Cadence::WORK_FALLBACK, 10),
            (Cadence::CLEANUP_FALLBACK, 12),
            (Cadence::OWNERS, 24),
        ] {
            for first in 0..period {
                let ticks = first..first + period;
                for id in [2, 3] {
                    assert_eq!(
                        ticks.clone().filter(|&t| cadence.due(t, false, id)).count(),
                        1
                    );
                }
                assert!(
                    ticks
                        .clone()
                        .all(|t| !cadence.due(t, false, 2) || !cadence.due(t, false, 3))
                );
            }
        }
        assert_eq!(
            (0..24)
                .filter(|&t| Cadence::WORK_FALLBACK.due(t, true, 2))
                .count(),
            4
        );
    }

    #[test]
    fn retry_jitter_is_bounded_even_after_counter_saturation() {
        let mut previous = 0;
        for count in [0, 1, 2, 3, 4, 5, u32::MAX] {
            let delay = retry_delay_ms(count, Uuid::from_u128(99));
            assert!((250..5000).contains(&delay));
            assert!(delay >= previous);
            previous = delay;
        }
        assert_ne!(
            retry_delay_ms(1, Uuid::from_u128(1)),
            retry_delay_ms(1, Uuid::from_u128(2))
        );
    }
}
