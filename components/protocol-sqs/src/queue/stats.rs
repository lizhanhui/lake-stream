use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

// One set per listener. Never label a sample with an account, queue or handle.
#[derive(Default)]
pub(crate) struct Stats {
    pub conflicts: AtomicU64,
    pub ambiguous: AtomicU64,
    pub stale_cursors: AtomicU64,
    pub kv_errors: AtomicU64,
    pub appends: AtomicU64,
    pub published: AtomicU64,
    pub payload_errors: AtomicU64,
    pub transfers: AtomicU64,
    pub transfer_rejected: AtomicU64,
    pub transfer_expired: AtomicU64,
    pub timers: AtomicU64,
    pub timer_lag_ms: AtomicU64,
    pub sweep_errors: AtomicU64,
    pub sweep_finished_ms: AtomicU64,
    pub notifications: AtomicU64,
    pub poll_probes: AtomicU64,
}

impl Stats {
    pub(crate) fn render(&self) -> String {
        let mut text = String::new();
        for (name, value) in [
            ("kv_conflicts_total", &self.conflicts),
            ("kv_ambiguous_writes_total", &self.ambiguous),
            ("kv_stale_cursors_total", &self.stale_cursors),
            ("kv_errors_total", &self.kv_errors),
            ("payload_appends_total", &self.appends),
            ("confirmed_publications_total", &self.published),
            ("payload_errors_total", &self.payload_errors),
            ("dlq_transfers_total", &self.transfers),
            ("dlq_rejections_total", &self.transfer_rejected),
            ("dlq_expired_total", &self.transfer_expired),
            ("timer_transitions_total", &self.timers),
            ("last_timer_lag_milliseconds", &self.timer_lag_ms),
            ("sweep_errors_total", &self.sweep_errors),
            ("last_sweep_timestamp_milliseconds", &self.sweep_finished_ms),
            ("poll_notifications_total", &self.notifications),
            ("poll_rechecks_total", &self.poll_probes),
        ] {
            let _ = writeln!(text, "sqs_{name} {}", value.load(Ordering::Relaxed));
        }
        text
    }
}
