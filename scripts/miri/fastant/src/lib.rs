//! Miri-only replacement for `fastant` (used by `fastrace`).
//!
//! The crates.io `fastant` calibrates its TSC via inline `cpuid` assembly in a
//! `#[ctor]`, which Miri cannot execute. This shim preserves the `Instant` /
//! `Anchor` API on top of `std::time::Instant` and is patched in only when
//! running `cargo miri`.

use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn base() -> &'static std::time::Instant {
    static BASE: OnceLock<std::time::Instant> = OnceLock::new();
    BASE.get_or_init(std::time::Instant::now)
}

fn now_ns() -> u64 {
    base().elapsed().as_nanos() as u64
}

/// Monotonic instant measured in nanoseconds since process start.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(u64);

impl Instant {
    /// Sentinel for "unset" instants (used by `fastrace` spans).
    pub const ZERO: Instant = Instant(u64::MAX);

    #[inline]
    pub fn now() -> Instant {
        Instant(now_ns())
    }

    #[inline]
    pub fn duration_since(&self, earlier: Instant) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }

    #[inline]
    pub fn checked_duration_since(&self, earlier: Instant) -> Option<Duration> {
        self.0.checked_sub(earlier.0).map(Duration::from_nanos)
    }

    #[inline]
    pub fn saturating_duration_since(&self, earlier: Instant) -> Duration {
        self.duration_since(earlier)
    }

    #[inline]
    pub fn elapsed(&self) -> Duration {
        Instant::now().duration_since(*self)
    }

    #[inline]
    pub fn checked_add(&self, duration: Duration) -> Option<Instant> {
        self.0.checked_add(duration.as_nanos() as u64).map(Instant)
    }

    #[inline]
    pub fn checked_sub(&self, duration: Duration) -> Option<Instant> {
        self.0.checked_sub(duration.as_nanos() as u64).map(Instant)
    }

    #[inline]
    pub fn as_unix_nanos(&self, anchor: &Anchor) -> u64 {
        anchor
            .unix_ns
            .saturating_add(self.0.saturating_sub(anchor.base_ns))
    }
}

/// Wall-clock anchor pairing a monotonic base instant with Unix epoch nanoseconds.
#[derive(Clone, Copy, Debug)]
pub struct Anchor {
    base_ns: u64,
    unix_ns: u64,
}

impl Anchor {
    #[inline]
    pub fn new() -> Anchor {
        let unix_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Anchor {
            base_ns: now_ns(),
            unix_ns,
        }
    }
}

impl Default for Anchor {
    fn default() -> Self {
        Self::new()
    }
}

pub fn is_tsc_available() -> bool {
    false
}
