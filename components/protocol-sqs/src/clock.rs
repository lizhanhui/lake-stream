//! Require the host time service to publish a bounded kernel NTP error.
#[cfg(all(target_os = "linux", any(target_env = "gnu", target_env = "musl")))]
use std::mem;

#[cfg(all(target_os = "linux", any(target_env = "gnu", target_env = "musl")))]
pub(crate) fn synchronized() -> bool {
    // SAFETY: timex contains only integer fields. A zero modes field requests
    // a read-only snapshot; the kernel writes into this live, exclusive buffer.
    let mut sample: libc::timex = unsafe { mem::zeroed() };
    // SAFETY: sample is initialized, aligned, and valid until the call returns.
    let state = unsafe { libc::adjtimex(&mut sample) };
    within_bounds(state, &sample)
}

#[cfg(not(all(target_os = "linux", any(target_env = "gnu", target_env = "musl"))))]
pub(crate) fn synchronized() -> bool {
    false
}

#[cfg(all(target_os = "linux", any(target_env = "gnu", target_env = "musl")))]
fn within_bounds(state: i32, sample: &libc::timex) -> bool {
    // STA_NANO changes the offset unit, not the error estimates.
    let limit_us = 250_000;
    let offset_limit = if sample.status & libc::STA_NANO != 0 {
        limit_us * 1000
    } else {
        limit_us
    };
    state == libc::TIME_OK
        && sample.status & (libc::STA_UNSYNC | libc::STA_CLOCKERR) == 0
        && (0..=limit_us).contains(&sample.maxerror)
        && (0..=limit_us).contains(&sample.esterror)
        && (-offset_limit..=offset_limit).contains(&sample.offset)
}

#[cfg(all(
    test,
    target_os = "linux",
    any(target_env = "gnu", target_env = "musl")
))]
mod tests {
    use super::*;

    fn sample() -> libc::timex {
        // SAFETY: timex consists entirely of integers and integer arrays.
        unsafe { mem::zeroed() }
    }

    #[test]
    #[ignore = "requires a synchronized host and read-only kernel clock access"]
    fn live_clock_preflight() {
        assert!(
            synchronized(),
            "kernel time sample unavailable or outside SQS tolerance"
        );
    }

    #[test]
    fn errors_and_unsynchronized_or_leap_states_fail_closed() {
        let mut tx = sample();
        assert!(within_bounds(libc::TIME_OK, &tx));
        for state in [
            -1,
            libc::TIME_ERROR,
            libc::TIME_INS,
            libc::TIME_DEL,
            libc::TIME_OOP,
        ] {
            assert!(!within_bounds(state, &tx));
        }
        for status in [libc::STA_UNSYNC, libc::STA_CLOCKERR] {
            tx.status = status;
            assert!(!within_bounds(libc::TIME_OK, &tx));
        }
    }

    #[test]
    fn kernel_error_bounds_are_always_in_microseconds() {
        let mut tx = sample();
        tx.status = libc::STA_NANO;
        tx.maxerror = 250_000;
        tx.esterror = 250_000;
        assert!(within_bounds(libc::TIME_OK, &tx));
        for bad in [-1, 250_001] {
            tx.maxerror = bad;
            assert!(!within_bounds(libc::TIME_OK, &tx));
            tx.maxerror = 250_000;
            tx.esterror = bad;
            assert!(!within_bounds(libc::TIME_OK, &tx));
            tx.esterror = 250_000;
        }
    }

    #[test]
    fn offset_limit_accounts_for_kernel_resolution_and_sign() {
        for (status, limit) in [(0, 250_000), (libc::STA_NANO, 250_000_000)] {
            let mut tx = sample();
            tx.status = status;
            for sign in [-1, 1] {
                tx.offset = limit * sign;
                assert!(within_bounds(libc::TIME_OK, &tx));
                tx.offset += sign;
                assert!(!within_bounds(libc::TIME_OK, &tx));
            }
        }
    }
}
