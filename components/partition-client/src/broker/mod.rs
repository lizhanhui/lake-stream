//! Typed broker metadata client built over `Managers` and a persistent connection pool.
//!
//! Owns request-ID generation, monotonic retry budgets, PM clock sampling for finite
//! `valid_until_ms` windows, and typed `BrokerClientError` translation.

#[cfg(test)]
mod tests;

pub use partition_api::broker::*;

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use partition_api::broker::validate::validate_broker_call;
use partition_api::control::{PmReply, PmRequest};
use partition_api::rpc;
use tokio::time::sleep;
use uuid::Uuid;

use crate::Managers;
use crate::pool::PmConnPool;

/// Default renewal / lifecycle RPC budget (preserves the existing 2 s renewal budget).
pub const LIFECYCLE_BUDGET: Duration = Duration::from_secs(2);
/// Per-endpoint cap inside a lifecycle retry budget (preserves the existing 750 ms cap).
pub const LIFECYCLE_PER_ENDPOINT_CAP: Duration = Duration::from_millis(750);
/// Default ordinary broker metadata RPC budget.
pub const ORDINARY_BUDGET: Duration = Duration::from_secs(5);
/// Per-endpoint cap for ordinary broker metadata RPCs.
pub const ORDINARY_PER_ENDPOINT_CAP: Duration = Duration::from_millis(1_500);
/// Default bulk page/chunk RPC budget.
pub const BULK_BUDGET: Duration = Duration::from_secs(8);
/// Per-endpoint cap for bulk page/chunk RPCs.
pub const BULK_PER_ENDPOINT_CAP: Duration = Duration::from_millis(3_000);
/// Maximum age of a cached PM clock sample before refreshing.
const CLOCK_SAMPLE_MAX_AGE: Duration = Duration::from_secs(30);

/// Typed error returned by [`BrokerMetadataClient`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BrokerClientError {
    /// Stable domain rejection returned by PM (including `Busy`, `Fenced`, `NotCoordinator`, `Conflict`).
    Broker(BrokerError),
    /// Routing, transport, deadline exhaustion, or quorum unavailability.
    Unavailable(String),
    /// Local client validation or unexpected reply type mismatch.
    Invalid(String),
}

impl fmt::Display for BrokerClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Broker(err) => write!(f, "PM broker metadata error: {err:?}"),
            Self::Unavailable(msg) => write!(f, "PM broker metadata unavailable: {msg}"),
            Self::Invalid(msg) => write!(f, "invalid PM broker metadata call: {msg}"),
        }
    }
}

impl std::error::Error for BrokerClientError {}

#[derive(Clone, Copy)]
struct ClockSample {
    pm_ms: u64,
    sampled_at: Instant,
}

impl ClockSample {
    fn estimated_now_ms(&self) -> u64 {
        let elapsed = self.sampled_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
        self.pm_ms.saturating_add(elapsed)
    }

    fn is_stale(&self) -> bool {
        self.sampled_at.elapsed() >= CLOCK_SAMPLE_MAX_AGE
    }
}

/// Cloneable typed client for PM broker metadata operations.
#[derive(Clone)]
pub struct BrokerMetadataClient {
    managers: Managers,
    pool: Arc<PmConnPool>,
    clock: Arc<Mutex<Option<ClockSample>>>,
    request_ttl_ms: u64,
}

impl BrokerMetadataClient {
    pub fn new(managers: Managers) -> Self {
        Self {
            managers,
            pool: Arc::new(PmConnPool::new()),
            clock: Arc::new(Mutex::new(None)),
            request_ttl_ms: DEFAULT_BROKER_REQUEST_TTL_MS,
        }
    }

    pub fn cluster(&self) -> &str {
        &self.managers.cluster
    }

    pub fn endpoints(&self) -> &[String] {
        &self.managers.endpoints
    }

    /// Record an authoritative PM wall-clock sample (called automatically on policy,
    /// registration, renewal, and time reads).
    pub fn record_pm_time(&self, pm_now_ms: u64) {
        *self.clock.lock().unwrap() = Some(ClockSample {
            pm_ms: pm_now_ms,
            sampled_at: Instant::now(),
        });
    }

    /// Estimate current PM wall time from the last authoritative sample, or fall back
    /// to local Unix ms if no sample exists yet (callers should refresh via `get_policy`
    /// or `cluster_now` before issuing mutations).
    pub fn estimated_pm_now_ms(&self) -> u64 {
        if let Some(sample) = *self.clock.lock().unwrap() {
            return sample.estimated_now_ms();
        }
        rpc::now_ms().unwrap_or(0)
    }

    /// Compute `valid_until_ms` for a fresh logical mutation using PM time, refreshing
    /// the cached clock sample if missing or stale.
    pub async fn next_valid_until_ms(&self) -> Result<u64, BrokerClientError> {
        let needs_refresh = {
            let guard = self.clock.lock().unwrap();
            guard.as_ref().is_none_or(ClockSample::is_stale)
        };
        if needs_refresh {
            let now = self.cluster_now().await?;
            self.record_pm_time(now);
        }
        Ok(self
            .estimated_pm_now_ms()
            .saturating_add(self.request_ttl_ms))
    }

    fn default_budget(class: PmAdmissionClass) -> (Duration, Duration) {
        match class {
            PmAdmissionClass::Lifecycle => (LIFECYCLE_BUDGET, LIFECYCLE_PER_ENDPOINT_CAP),
            PmAdmissionClass::Ordinary => (ORDINARY_BUDGET, ORDINARY_PER_ENDPOINT_CAP),
            PmAdmissionClass::Bulk => (BULK_BUDGET, BULK_PER_ENDPOINT_CAP),
        }
    }

    /// Execute a `BrokerCall` against PM endpoints within an overall monotonic `budget`,
    /// retrying `Unavailable` / `Busy` across endpoints with bounded backoff while keeping
    /// the exact same logical request identity.
    pub async fn call(
        &self,
        call: BrokerCall,
        budget_override: Option<Duration>,
    ) -> Result<(BrokerResult, bool), BrokerClientError> {
        if self.managers.endpoints.is_empty()
            || self.managers.endpoints.len() > 16
            || self.managers.cluster.is_empty()
        {
            return Err(BrokerClientError::Invalid(
                "invalid PM endpoints or cluster".into(),
            ));
        }
        if let Err(err) = validate_broker_call(&self.managers.cluster, &call) {
            return Err(BrokerClientError::Broker(err));
        }

        let class = call.admission_class();
        let (default_budget, per_endpoint_cap) = Self::default_budget(class);
        let budget = budget_override.unwrap_or(default_budget);
        let deadline = Instant::now() + budget;
        let request = PmRequest::Broker {
            cluster: self.managers.cluster.clone(),
            call,
        };

        let mut backoff_ms = 20u64;
        let mut saw_busy = false;
        loop {
            let now = Instant::now();
            if now >= deadline {
                return if saw_busy {
                    Err(BrokerClientError::Broker(BrokerError::Busy))
                } else {
                    Err(BrokerClientError::Unavailable(
                        "PM control request budget exhausted".into(),
                    ))
                };
            }

            for addr in &self.managers.endpoints {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let attempt_budget = remaining.min(per_endpoint_cap);
                match self
                    .pool
                    .exchange(addr, class, &request, attempt_budget)
                    .await
                {
                    Some(PmReply::Broker(BrokerReply::Ok { result, replay })) => {
                        self.observe_result_clock(&result);
                        return Ok((result, replay));
                    }
                    Some(PmReply::Broker(BrokerReply::Rejected(BrokerError::Busy))) => {
                        saw_busy = true;
                    }
                    Some(PmReply::Broker(BrokerReply::Rejected(err))) => {
                        return Err(BrokerClientError::Broker(err));
                    }
                    Some(PmReply::Unavailable) | None => {}
                    Some(_) => {
                        return Err(BrokerClientError::Invalid(
                            "unexpected non-Broker PmReply variant".into(),
                        ));
                    }
                }
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                continue;
            }
            sleep(Duration::from_millis(backoff_ms).min(remaining)).await;
            backoff_ms = (backoff_ms * 2).min(200);
        }
    }

    fn observe_result_clock(&self, result: &BrokerResult) {
        match result {
            BrokerResult::BrokerPolicy(r) => self.record_pm_time(r.now_ms),
            BrokerResult::Register(r) => self.record_pm_time(r.committed_at_ms),
            BrokerResult::Renew(r) => self.record_pm_time(r.committed_at_ms),
            BrokerResult::ClusterNow { now_ms } => self.record_pm_time(*now_ms),
            BrokerResult::DeathAndNow(r) => self.record_pm_time(r.now_ms),
            BrokerResult::DeathCandidates(p) => self.record_pm_time(p.now_ms),
            BrokerResult::LivePeers(p) => self.record_pm_time(p.eval_time_ms),
            _ => {}
        }
    }

    /// Execute a read-only `BrokerQuery`.
    pub async fn query(
        &self,
        query: BrokerQuery,
        budget: Option<Duration>,
    ) -> Result<BrokerResult, BrokerClientError> {
        let (res, _) = self.call(BrokerCall::Query(query), budget).await?;
        Ok(res)
    }

    /// Execute a `BrokerMutation` with a freshly generated `request_id` and PM-clock-derived
    /// `valid_until_ms`.
    pub async fn mutate(
        &self,
        caller: BrokerCaller,
        op: BrokerMutation,
        budget: Option<Duration>,
    ) -> Result<(BrokerResult, bool), BrokerClientError> {
        let valid_until_ms = self.next_valid_until_ms().await?;
        self.mutate_with_identity(Uuid::new_v4(), valid_until_ms, caller, op, budget)
            .await
    }

    /// Execute or retry a `BrokerMutation` using caller-owned `(request_id, valid_until_ms)`
    /// so timeouts and failovers reuse the exact same logical identity.
    pub async fn mutate_with_identity(
        &self,
        request_id: Uuid,
        valid_until_ms: u64,
        caller: BrokerCaller,
        op: BrokerMutation,
        budget: Option<Duration>,
    ) -> Result<(BrokerResult, bool), BrokerClientError> {
        let req = BrokerMutateRequest {
            request_id,
            valid_until_ms,
            caller,
            op,
        };
        self.call(BrokerCall::Mutate(req), budget).await
    }

    // ── Registry & clock convenience wrappers ────────────────────────────

    pub async fn get_policy(&self) -> Result<BrokerPolicyResult, BrokerClientError> {
        match self.query(BrokerQuery::GetBrokerPolicy, None).await? {
            BrokerResult::BrokerPolicy(r) => Ok(r),
            other => Err(BrokerClientError::Invalid(format!(
                "expected BrokerPolicy, got {other:?}"
            ))),
        }
    }

    pub async fn get_registration(
        &self,
        broker_id: i32,
    ) -> Result<Option<BrokerNodeRecord>, BrokerClientError> {
        match self
            .query(BrokerQuery::GetRegistration { broker_id }, None)
            .await?
        {
            BrokerResult::Registration(r) => Ok(r),
            other => Err(BrokerClientError::Invalid(format!(
                "expected Registration, got {other:?}"
            ))),
        }
    }

    pub async fn lookup_boot(&self, boot_id: Uuid) -> Result<BootStatus, BrokerClientError> {
        match self
            .query(BrokerQuery::LookupBoot { boot_id }, None)
            .await?
        {
            BrokerResult::BootStatus(s) => Ok(s),
            other => Err(BrokerClientError::Invalid(format!(
                "expected BootStatus, got {other:?}"
            ))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register(
        &self,
        request_id: Uuid,
        valid_until_ms: u64,
        boot_id: Uuid,
        requested_id: Option<i32>,
        observed_peer: Option<Peer>,
        incarnation_id: u64,
        advertisement: BrokerAdvertisement,
    ) -> Result<(RegisterOutcome, bool), BrokerClientError> {
        let op = BrokerMutation::Register {
            requested_id,
            observed_peer,
            incarnation_id,
            advertisement,
        };
        let (res, replay) = self
            .mutate_with_identity(
                request_id,
                valid_until_ms,
                BrokerCaller::Boot(boot_id),
                op,
                None,
            )
            .await?;
        match res {
            BrokerResult::Register(o) => Ok((o, replay)),
            other => Err(BrokerClientError::Invalid(format!(
                "expected Register outcome, got {other:?}"
            ))),
        }
    }

    pub async fn renew(
        &self,
        request_id: Uuid,
        valid_until_ms: u64,
        peer: Peer,
        seq: u64,
    ) -> Result<(RenewOutcome, bool), BrokerClientError> {
        let (res, replay) = self
            .mutate_with_identity(
                request_id,
                valid_until_ms,
                BrokerCaller::Registered(peer),
                BrokerMutation::Renew { seq },
                Some(LIFECYCLE_BUDGET),
            )
            .await?;
        match res {
            BrokerResult::Renew(o) => Ok((o, replay)),
            other => Err(BrokerClientError::Invalid(format!(
                "expected Renew outcome, got {other:?}"
            ))),
        }
    }

    pub async fn list_live(
        &self,
        cursor: Option<BrokerCursor>,
    ) -> Result<LivePeersPage, BrokerClientError> {
        match self.query(BrokerQuery::ListLive { cursor }, None).await? {
            BrokerResult::LivePeers(p) => Ok(p),
            other => Err(BrokerClientError::Invalid(format!(
                "expected LivePeers, got {other:?}"
            ))),
        }
    }

    pub async fn check_registration(
        &self,
        peer: Peer,
    ) -> Result<RegistrationStatus, BrokerClientError> {
        match self
            .query(BrokerQuery::CheckRegistration { peer }, None)
            .await?
        {
            BrokerResult::RegistrationStatus(s) => Ok(s),
            other => Err(BrokerClientError::Invalid(format!(
                "expected RegistrationStatus, got {other:?}"
            ))),
        }
    }

    pub async fn stop_peer(&self, peer: Peer) -> Result<(), BrokerClientError> {
        let (res, _) = self
            .mutate(BrokerCaller::Registered(peer), BrokerMutation::Stop, None)
            .await?;
        match res {
            BrokerResult::Ack | BrokerResult::DeathAndNow(_) => Ok(()),
            other => Err(BrokerClientError::Invalid(format!(
                "expected Ack for Stop, got {other:?}"
            ))),
        }
    }

    pub async fn confirm_expired(
        &self,
        caller: Peer,
        target: Peer,
    ) -> Result<DeathAndNowResult, BrokerClientError> {
        let (res, _) = self
            .mutate(
                BrokerCaller::Registered(caller),
                BrokerMutation::ConfirmExpired { target },
                None,
            )
            .await?;
        match res {
            BrokerResult::DeathAndNow(r) => Ok(r),
            other => Err(BrokerClientError::Invalid(format!(
                "expected DeathAndNow, got {other:?}"
            ))),
        }
    }

    pub async fn cluster_now(&self) -> Result<u64, BrokerClientError> {
        match self.query(BrokerQuery::ClusterNow, None).await? {
            BrokerResult::ClusterNow { now_ms } => Ok(now_ms),
            other => Err(BrokerClientError::Invalid(format!(
                "expected ClusterNow, got {other:?}"
            ))),
        }
    }

    pub async fn death_and_now(
        &self,
        target: Peer,
    ) -> Result<DeathAndNowResult, BrokerClientError> {
        match self
            .query(BrokerQuery::DeathAndNow { target }, None)
            .await?
        {
            BrokerResult::DeathAndNow(r) => Ok(r),
            other => Err(BrokerClientError::Invalid(format!(
                "expected DeathAndNow, got {other:?}"
            ))),
        }
    }

    pub async fn list_death_candidates(
        &self,
        after: Option<DeathCandidate>,
        limit: u32,
    ) -> Result<DeathCandidatesPage, BrokerClientError> {
        match self
            .query(BrokerQuery::ListDeathCandidates { after, limit }, None)
            .await?
        {
            BrokerResult::DeathCandidates(p) => Ok(p),
            other => Err(BrokerClientError::Invalid(format!(
                "expected DeathCandidates, got {other:?}"
            ))),
        }
    }

    pub async fn collect_deaths(
        &self,
        caller: Peer,
        candidates: Vec<DeathCandidate>,
    ) -> Result<CollectDeathsResult, BrokerClientError> {
        let (res, _) = self
            .mutate(
                BrokerCaller::Registered(caller),
                BrokerMutation::CollectDeaths { candidates },
                None,
            )
            .await?;
        match res {
            BrokerResult::CollectDeaths(r) => Ok(r),
            other => Err(BrokerClientError::Invalid(format!(
                "expected CollectDeaths, got {other:?}"
            ))),
        }
    }
}
