use std::sync::atomic::{AtomicUsize, Ordering};

use broker_core::errors::BrokerError;

use super::WillCoordinator;
use super::coordinator::failure;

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

    #[cfg(feature = "fault-injection")]
    pub fn arm_fail_after_cleanup(&self, count: usize) {
        self.background
            .fail_after_cleanup
            .store(count, Ordering::Relaxed);
    }
}
