//! Independent Will oracle. A released generation leaves the session, so neither a resume
//! nor the next connection's Will can replace it. The clock is supplied by the caller.

#[derive(Clone, Debug)]
pub(crate) struct ClosedSession<T> {
    expires_at_ms: Option<u64>,
    pending: Option<(u64, T)>,
}

impl<T> ClosedSession<T> {
    /// `None` means no valid client DISCONNECT (including a server-initiated close).
    /// A valid DISCONNECT with the reason omitted is normalized to `Some(0)`.
    pub(crate) fn new(
        now_ms: u64,
        expiry_secs: u32,
        disconnect_reason: Option<u8>,
        will: Option<(u32, T)>,
    ) -> Self {
        let after = |secs: u32| now_ms.saturating_add(u64::from(secs) * 1000);
        let expires_at_ms = (expiry_secs != u32::MAX).then(|| after(expiry_secs));
        let pending = will
            .filter(|_| disconnect_reason != Some(0))
            .map(|(delay, message)| (after(delay.min(expiry_secs)), message));
        Self {
            expires_at_ms,
            pending,
        }
    }

    pub(crate) fn expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms.is_some_and(|end| end <= now_ms)
    }

    pub(crate) fn take_due(&mut self, now_ms: u64) -> Option<T> {
        self.pending
            .take_if(|(due, _)| *due <= now_ms)
            .map(|(_, message)| message)
    }

    /// Consume the old session decision before arming any replacement. For a live takeover
    /// `now_ms` is the close instant itself; for an offline session it may be much later.
    pub(crate) fn reconnect(mut self, now_ms: u64, clean_start: bool) -> (bool, Option<T>) {
        if clean_start || self.expired(now_ms) {
            return (false, self.pending.map(|(_, message)| message));
        }
        (true, self.take_due(now_ms))
    }
}

#[test]
fn only_normal_disconnect_discards_the_will_even_at_session_end() {
    for reason in [Some(0), Some(4), Some(0x80), Some(0x82), None] {
        let mut session = ClosedSession::new(100, 0, reason, Some((30, "old")));
        assert!(session.expired(100));
        assert_eq!(session.take_due(100), (reason != Some(0)).then_some("old"));
        assert_eq!(session.take_due(101), None);
    }
}

#[test]
fn session_end_caps_delay_but_infinite_expiry_does_not_make_delay_infinite() {
    for (delay, expiry) in [(30, 10), (10, 30), (10, 10), (u32::MAX, u32::MAX)] {
        let mut session = ClosedSession::new(42, expiry, Some(4), Some((delay, "will")));
        let due = 42 + u64::from(delay.min(expiry)) * 1000;
        assert_eq!(session.take_due(due - 1), None);
        assert_eq!(session.take_due(due), Some("will"));
        assert_eq!(session.take_due(due + 1), None);
        assert_eq!(session.expired(due), expiry != u32::MAX && expiry <= delay);
    }

    let mut late = ClosedSession::new(u64::MAX - 1, 60, None, Some((1, "late")));
    assert_eq!(late.take_due(u64::MAX - 1), None);
    assert_eq!(late.take_due(u64::MAX), Some("late"));
}

#[test]
fn takeover_and_resume_only_cancel_before_due_in_the_same_session() {
    // Closed at 100ms. The Will is due at 1100ms and the session ends at 2100ms.
    for (now, clean, present, released) in [
        (100, false, true, None),
        (100, true, false, Some("old")),
        (1099, false, true, None),
        (1099, true, false, Some("old")),
        (1100, false, true, Some("old")),
        (1101, false, true, Some("old")),
        (2100, false, false, Some("old")),
        (2101, true, false, Some("old")),
    ] {
        let closed = ClosedSession::new(100, 2, None, Some((1, "old")));
        assert_eq!(closed.reconnect(now, clean), (present, released));
    }
    for (delay, expiry, present) in [(0, 60, true), (0, u32::MAX, true), (30, 0, false)] {
        let closed = ClosedSession::new(100, expiry, None, Some((delay, "old")));
        assert_eq!(closed.reconnect(100, false), (present, Some("old")));
    }
}

#[test]
fn a_timer_winner_is_not_released_again_or_replaced_on_reconnect() {
    let mut session = ClosedSession::new(100, 10, Some(4), Some((1, "old")));
    let released = session.take_due(1100);
    assert_eq!(session.reconnect(1100, true), (false, None));
    let mut next = ClosedSession::new(1101, 0, None, Some((0, "new")));
    assert_eq!([released, next.take_due(1101)], [Some("old"), Some("new")]);
}
