//! MQTT session and Will deadlines. All inputs concern the *old* session;
//! the new CONNECT's expiry and Will do not affect its predecessor.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseDecision {
    Cancel,
    Trigger,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Cancel,
    Wait(u64),
    Release(u64),
}

pub(crate) fn resumable(clean_start: bool, expiry_secs: u32, end: Option<u64>, now: u64) -> bool {
    !clean_start && expiry_secs > 0 && end.is_none_or(|end| now < end)
}

pub(crate) fn compute_expires_at(close: u64, expiry_secs: u32) -> Option<u64> {
    (expiry_secs != u32::MAX).then(|| close.saturating_add(u64::from(expiry_secs) * 1000))
}

pub(crate) fn deadline(close: u64, delay_secs: u32, session_end: Option<u64>) -> u64 {
    // Unlike Session Expiry, even u32::MAX is a finite Will Delay.
    close
        .saturating_add(u64::from(delay_secs) * 1000)
        .min(session_end.unwrap_or(u64::MAX))
}

pub(crate) fn on_close(decision: CloseDecision, due: u64, now: u64) -> Decision {
    match decision {
        CloseDecision::Cancel => Decision::Cancel,
        CloseDecision::Trigger if due <= now => Decision::Release(due),
        CloseDecision::Trigger => Decision::Wait(due),
    }
}

pub(crate) fn on_takeover(resume: bool, due: u64, now: u64) -> Decision {
    if resume && now < due {
        Decision::Cancel
    } else {
        Decision::Release(due.min(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_takeover_only_suppresses_positive_delay_on_same_session() {
        for clean in [true, false] {
            for expiry in [0, 1, u32::MAX] {
                let resume = resumable(clean, expiry, None, 100);
                assert_eq!(resume, !clean && expiry != 0);
                assert_eq!(
                    on_takeover(resume, deadline(100, 0, None), 100),
                    Decision::Release(100)
                );
                let expected = if resume {
                    Decision::Cancel
                } else {
                    Decision::Release(100)
                };
                assert_eq!(on_takeover(resume, deadline(100, 10, None), 100), expected);
            }
        }
    }

    #[test]
    fn waiting_resume_has_a_strict_deadline() {
        let end = compute_expires_at(100, 30);
        let due = deadline(100, 1, end);
        assert_eq!(due, 1_100);
        for now in [due - 1, due, due + 1] {
            let resume = resumable(false, 30, end, now);
            assert!(resume);
            let expected = if now < due {
                Decision::Cancel
            } else {
                Decision::Release(due)
            };
            assert_eq!(on_takeover(resume, due, now), expected);
            assert_eq!(
                on_takeover(false, due, now),
                Decision::Release(now.min(due))
            );
        }
        assert!(!resumable(false, 30, end, 30_100));
        assert_eq!(on_takeover(false, due, 30_100), Decision::Release(due));
    }

    #[test]
    fn delayed_close_retries_do_not_restart_delay_or_postpone_expiry() {
        let due = deadline(10, 30, compute_expires_at(10, 10));
        assert_eq!(due, 10_010);
        assert_eq!(
            on_close(CloseDecision::Trigger, due, due - 1),
            Decision::Wait(due)
        );
        for now in [due, due + 1, u64::MAX] {
            assert_eq!(
                on_close(CloseDecision::Trigger, due, now),
                Decision::Release(due)
            );
            assert_eq!(on_close(CloseDecision::Cancel, due, now), Decision::Cancel);
        }
        assert_eq!(deadline(10, 30, compute_expires_at(10, 0)), 10);
    }

    #[test]
    fn only_session_expiry_has_an_infinite_sentinel() {
        assert_eq!(compute_expires_at(10, u32::MAX), None);
        assert_eq!(deadline(10, u32::MAX, None), 4_294_967_295_010);
        assert_eq!(deadline(u64::MAX - 10, 1, None), u64::MAX);
        assert_eq!(compute_expires_at(u64::MAX - 10, 1), Some(u64::MAX));
    }
}
