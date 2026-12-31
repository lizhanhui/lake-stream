//! Leader-local placement checks. Heartbeats never enter the replicated state machine.
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use partition_api::Assignment;
use uuid::Uuid;

use super::{LivenessState, LivenessTracker, ObservedServer, STORAGE_CLASS_MEMORY};
use crate::{Catalog, PartitionSpec, TableProfile, View};

pub(crate) enum Target {
    New(u64),
    Claim(Uuid),
}

impl ObservedServer {
    pub(super) fn supports(&self, profile: &TableProfile) -> bool {
        self.report.supports_managed_failover
            && self.report.storage_class == profile.storage_class
            && self.report.replication_factor == profile.replication_factor
    }
}

#[derive(Default)]
struct Reservations {
    serving: u32,
    loading: u32,
}

pub(super) struct Placement<'a> {
    catalog: &'a Catalog,
    reservations: BTreeMap<u64, Reservations>,
    now: Instant,
    timeout: Duration,
}

impl<'a> Placement<'a> {
    pub(super) fn new(catalog: &'a Catalog, now: Instant, timeout: Duration) -> Self {
        let mut reservations = BTreeMap::<u64, Reservations>::new();
        for a in catalog.map.routes.values() {
            reservations.entry(a.server_id).or_default().serving += 1;
        }
        for p in catalog.pending.values() {
            reservations
                .entry(p.assignment.server_id)
                .or_default()
                .loading += 1;
        }
        for (pid, t) in &catalog.transfers {
            if t.recovery.is_none() && !catalog.pending.contains_key(pid) {
                reservations.entry(t.target.server_id).or_default().loading += 1;
            }
        }
        Self {
            catalog,
            reservations,
            now,
            timeout,
        }
    }

    fn available(&self, obs: &ObservedServer, required: Option<&TableProfile>) -> bool {
        let report = &obs.report;
        let Some(reg) = self.catalog.map.servers.get(&report.server_id) else {
            return false;
        };
        !obs.ambiguous_session
            && self.now.saturating_duration_since(obs.last_seen) < self.timeout
            && report.ready
            && !report.draining
            && report.supports_managed_failover
            && report.storage_class != STORAGE_CLASS_MEMORY
            && report.replication_factor != 0
            && reg.incarnation == report.incarnation
            && reg.endpoint == report.endpoint
            && required.is_none_or(|profile| obs.supports(profile))
    }

    fn eligible(&self, obs: &ObservedServer, required: Option<&TableProfile>) -> Option<u32> {
        if !self.available(obs, required) {
            return None;
        }
        let report = &obs.report;
        // Ready may already be committed while the latest heartbeat still reports zero.
        let used = self
            .reservations
            .get(&report.server_id)
            .map_or(report.hosted_ranges, |r| {
                report
                    .hosted_ranges
                    .max(r.serving)
                    .saturating_add(r.loading)
            });
        let cap = if report.capacity_ranges == 0 {
            64
        } else {
            report.capacity_ranges
        };
        (used < cap).then_some(used)
    }

    pub(super) fn select(
        &self,
        state: &LivenessState,
        spec: &PartitionSpec,
        source: Option<&Assignment>,
        exclude: Option<u64>,
    ) -> Option<(u64, Uuid)> {
        let required = self.catalog.map.profiles.get(&spec.range.table.0);
        let hints = source.and_then(|a| state.source_hints.get(&a.server_id));
        let source_domain = hints.map_or("", |h| h.failure_domain.as_str());
        state
            .servers
            .iter()
            .filter_map(|(&sid, obs)| {
                let report = &obs.report;
                if Some(sid) == exclude
                    || source.is_some_and(|a| report.incarnation == a.incarnation)
                    || state
                        .rejected
                        .get(&(spec.range.id.0, sid))
                        .is_some_and(|r| {
                            r.incarnation == report.incarnation && r.session == report.session
                        })
                {
                    return None;
                }
                let used = self.eligible(obs, required)?;
                // Administrative layouts have no durable profile; preserve source matching there.
                if required.is_none()
                    && hints.is_some_and(|h| {
                        h.storage_class != report.storage_class
                            || (h.replication_factor != 0
                                && h.replication_factor != report.replication_factor)
                    })
                {
                    return None;
                }
                let same_domain =
                    !source_domain.is_empty() && source_domain == report.failure_domain;
                Some(((same_domain, used, sid), report.incarnation))
            })
            .min_by_key(|(score, _)| *score)
            .map(|((_, _, sid), inc)| (sid, inc))
    }
}

impl LivenessTracker {
    pub(crate) fn accepts_target(
        &self,
        view: &View,
        spec: &PartitionSpec,
        target: Target,
        timeout: Duration,
    ) -> bool {
        let Some(profile) = view.catalog.map.profiles.get(&spec.range.table.0) else {
            return true;
        };
        let placement = Placement::new(&view.catalog, Instant::now(), timeout);
        let state = self.state.lock().unwrap();
        if state.term != view.term {
            return false;
        }
        match target {
            Target::New(id) => state
                .servers
                .get(&id)
                .is_some_and(|obs| placement.eligible(obs, Some(profile)).is_some()),
            Target::Claim(session) => {
                // The pending assignment already reserved capacity. Revalidate its boot and
                // WAL capability, but do not require another free slot to claim this one.
                let Some(pending) = view.catalog.pending.get(&spec.range.id.0) else {
                    return false;
                };
                state
                    .servers
                    .get(&pending.assignment.server_id)
                    .is_some_and(|obs| {
                        obs.report.session == session && placement.available(obs, Some(profile))
                    })
            }
        }
    }
}
