//! Admission for a broker boot. Only the current PM leader can compare boot
//! liveness. The catalog rechecks the term, revision and predecessor on commit.
use std::time::{Duration, Instant};

use super::LivenessTracker;
use crate::{
    Change, Command, Enrollment, Local, Outcome, PartitionMap, PsHeartbeat, Rejection, Reply,
    Result,
};

impl LivenessTracker {
    pub(super) fn observe_registrations(&self, term: u64, map: &PartitionMap, now: Instant) {
        let mut state = self.state.lock().unwrap();
        if state.term != term {
            state.reset_for_term(term, now);
        }
        state.unseen.retain(|id, _| map.enrolled.contains_key(id));
        for &id in map.enrolled.keys() {
            state.unseen.entry(id).or_insert(now);
        }
    }

    fn expired(&self, term: u64, id: u64, timeout: Duration) -> bool {
        let state = self.state.lock().unwrap();
        let now = Instant::now();
        // Start the initial window on observation, concurrently with leader grace.
        // A later heartbeat supersedes it, including for a newly committed boot.
        let seen = state
            .servers
            .get(&id)
            .map(|obs| obs.last_seen)
            .or_else(|| state.unseen.get(&id).copied());
        state.term == term
            && seen.is_some_and(|seen| now.saturating_duration_since(seen) >= timeout)
    }
}

impl Local {
    pub(crate) async fn enroll(
        &self,
        term: u64,
        expected_revision: u64,
        boot: Enrollment,
    ) -> Result<Outcome> {
        // Serialize the liveness check and retirement with heartbeat admission.
        let _guard = self.registration_gate.write().await;
        let view = self.view().await?;
        if term != view.term {
            return Ok(Err(Rejection::StaleTerm));
        }
        let catalog = &view.catalog;
        if let Some(revision) = catalog.enrolled_revision(&boot) {
            return Ok(Ok(revision));
        }
        if catalog.map.revision != expected_revision {
            return Ok(Err(Rejection::StaleRevision));
        }
        let current = catalog.registration(&boot.endpoint).map_or(0, |s| s.id);
        if current != boot.previous_id {
            return Ok(Err(Rejection::StaleAssignment));
        }
        self.liveness
            .observe_registrations(term, &catalog.map, Instant::now());
        if current != 0 {
            if !catalog.map.enrolled.contains_key(&current) {
                return Ok(Err(Rejection::InvalidServer));
            }
            if !self.liveness.expired(term, current, self.heartbeat_timeout) {
                return Ok(Err(Rejection::Busy));
            }
        }
        // Commit retirement with the next allocation. This keeps the high ID
        // active and makes heartbeat admission and pruning mutually exclusive.
        let prune = catalog
            .map
            .enrolled
            .keys()
            .copied()
            .filter(|&id| {
                id != current
                    && self.liveness.expired(term, id, self.heartbeat_timeout)
                    && !catalog.referenced(id)
            })
            .collect();
        let command = Command {
            term,
            expected_revision,
            request: boot.incarnation,
            change: Change::Enroll { boot, prune },
        };
        self.commit(command).await
    }

    pub(crate) async fn heartbeat(&self, report: PsHeartbeat) -> Result<Reply> {
        let _guard = self.registration_gate.read().await;
        let view = self.view().await?;
        let map = &view.catalog.map;
        if report.session.is_nil()
            || !map.servers.get(&report.server_id).is_some_and(|s| {
                s.incarnation == report.incarnation && s.endpoint == report.endpoint
            })
            || map
                .enrolled
                .get(&report.server_id)
                .is_some_and(|s| *s != report.session)
        {
            return Ok(Reply::Outcome(Err(Rejection::InvalidServer)));
        }
        self.liveness
            .record_heartbeat(view.term, report, Instant::now());
        Ok(Reply::HeartbeatAck { term: view.term })
    }
}
#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    #[test]
    fn unseen_registration_expires_after_one_observation_window() {
        let tracker = LivenessTracker::default();
        let window = Duration::from_secs(20);
        let start = Instant::now() - window;
        let mut map = PartitionMap::default();
        map.enrolled.insert(1, Uuid::new_v4());
        tracker.observe_registrations(1, &map, start);
        assert!(tracker.expired(1, 1, window));
        map.enrolled.insert(2, Uuid::new_v4());
        tracker.observe_registrations(1, &map, Instant::now());
        assert!(!tracker.expired(1, 2, window));
        tracker.observe_registrations(2, &map, Instant::now());
        assert!(!tracker.expired(2, 1, window));
    }
}
