use crate::{
    control::{Change, Command, Directory, Enrollment, PmReply, PmRequest, Rejection, Server},
    *,
};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct Managers {
    pub cluster: String,
    /// General (ordinary/bulk) PM control endpoints (`host:port`).
    pub endpoints: Vec<String>,
    /// Dedicated lifecycle PM control endpoints (`host:port`) for placement, PS heartbeats,
    /// broker registration/renewal, and `lsctl` operations. Must be disjoint from `endpoints`.
    pub lifecycle_endpoints: Vec<String>,
}

#[cfg(test)]
mod tests;

impl Managers {
    /// Construct a validated [`Managers`] handle with distinct general and lifecycle endpoint lists.
    pub fn new(
        cluster: impl Into<String>,
        endpoints: Vec<String>,
        lifecycle_endpoints: Vec<String>,
    ) -> Result<Self> {
        let m = Self {
            cluster: cluster.into(),
            endpoints,
            lifecycle_endpoints,
        };
        m.validate()?;
        Ok(m)
    }

    /// Validate cluster name and both PM endpoint lists (nonempty, bounded, trimmed-distinct).
    pub fn validate(&self) -> Result<()> {
        if self.cluster.trim().is_empty()
            || self.endpoints.is_empty()
            || self.endpoints.len() > 16
            || self.lifecycle_endpoints.is_empty()
            || self.lifecycle_endpoints.len() > 16
            || self.endpoints.iter().any(|e| e.trim().is_empty())
            || self.lifecycle_endpoints.iter().any(|e| e.trim().is_empty())
        {
            return Err(invalid(
                "invalid PM cluster, general endpoints, or lifecycle endpoints",
            ));
        }
        for ep in &self.endpoints {
            let trimmed = ep.trim();
            if self
                .lifecycle_endpoints
                .iter()
                .any(|le| le.trim() == trimmed)
            {
                return Err(invalid(
                    "PM general endpoints and lifecycle endpoints must be distinct",
                ));
            }
        }
        Ok(())
    }

    /// Single authoritative endpoint selector shared by PS placement and broker metadata clients.
    /// Never falls back across admission classes.
    pub fn endpoints_for(&self, class: partition_api::broker::PmAdmissionClass) -> &[String] {
        match class {
            partition_api::broker::PmAdmissionClass::Lifecycle => &self.lifecycle_endpoints,
            partition_api::broker::PmAdmissionClass::Ordinary
            | partition_api::broker::PmAdmissionClass::Bulk => &self.endpoints,
        }
    }

    /// Construct a cloneable typed [`crate::BrokerMetadataClient`] sharing these PM endpoints.
    pub fn broker_metadata(&self) -> crate::BrokerMetadataClient {
        crate::BrokerMetadataClient::new(self.clone())
    }

    async fn await_directory(&self) -> Result<Directory> {
        loop {
            match self.directory().await {
                Err(Error::Unavailable { .. }) => sleep(Duration::from_millis(100)).await,
                result => return result,
            }
        }
    }

    /// Create once per process boot. Keep this intent, even if enrollment times out.
    pub async fn prepare_enrollment(&self, endpoint: String, session: Uuid) -> Result<Enrollment> {
        let directory = timeout(Duration::from_secs(30), self.await_directory())
            .await
            .map_err(|_| UnavailableSnafu.build())??;
        let previous_id = directory
            .map
            .servers
            .values()
            .find(|s| s.endpoint == endpoint)
            .map_or(0, |s| s.id);
        Ok(Enrollment {
            endpoint,
            session,
            incarnation: Uuid::new_v4(),
            previous_id,
            observed_revision: directory.map.revision,
        })
    }

    /// Resolve a possibly committed boot through authoritative directory readback.
    pub async fn enroll(&self, boot: &Enrollment) -> Result<(Server, Directory)> {
        let mut directory = timeout(Duration::from_secs(30), self.await_directory())
            .await
            .map_err(|_| UnavailableSnafu.build())??;
        let budget =
            Duration::from_millis(directory.heartbeat_timeout_ms) + Duration::from_secs(30);
        let registration = async {
            loop {
                let owner = directory
                    .map
                    .servers
                    .values()
                    .find(|s| s.endpoint == boot.endpoint);
                if let Some(server) = owner
                    && server.incarnation == boot.incarnation
                    && directory.map.enrolled.get(&server.id) == Some(&boot.session)
                {
                    return Ok((server.clone(), directory));
                }
                // A concurrent boot won the endpoint. Never rebase this boot on the winner.
                if owner.map_or(0, |s| s.id) != boot.previous_id {
                    return StaleRouteSnafu.fail();
                }
                let request = PmRequest::Enroll {
                    cluster: self.cluster.clone(),
                    term: directory.term,
                    expected_revision: directory.map.revision,
                    boot: boot.clone(),
                };
                match self.call(request).await {
                    Ok(PmReply::Outcome(Ok(_))) => {}
                    Ok(PmReply::Outcome(Err(
                        Rejection::Busy | Rejection::StaleTerm | Rejection::StaleRevision,
                    )))
                    | Err(Error::Unavailable { .. }) => sleep(Duration::from_millis(100)).await,
                    Ok(PmReply::Outcome(Err(Rejection::InvalidServer))) => {
                        return Err(invalid("invalid PS endpoint or registration"));
                    }
                    _ => return StaleRouteSnafu.fail(),
                }
                directory = self.await_directory().await?;
            }
        };
        timeout(budget, registration)
            .await
            .map_err(|_| UnavailableSnafu.build())?
    }

    async fn call(&self, request: PmRequest) -> Result<PmReply> {
        self.validate()?;
        static SHARED_POOL: std::sync::OnceLock<crate::pool::PmConnPool> =
            std::sync::OnceLock::new();
        let pool = SHARED_POOL.get_or_init(crate::pool::PmConnPool::new);
        let class = request.admission_class();
        let endpoints = self.endpoints_for(class);
        // Endpoint failover is for outages, not routine leader discovery. Keep
        // all attempts inside the supervisor's two-second renewal budget.
        let end = rpc::now_ms()? + 2_000;
        for addr in endpoints {
            let now = rpc::now_ms()?;
            let budget_ms = end.saturating_sub(now).min(750);
            if budget_ms == 0 {
                break;
            }
            if let Some(reply) = pool
                .exchange(addr, class, &request, Duration::from_millis(budget_ms))
                .await
                && !matches!(reply, PmReply::Unavailable)
            {
                return Ok(reply);
            }
        }
        UnavailableSnafu.fail()
    }

    pub async fn directory(&self) -> Result<Directory> {
        match self
            .call(PmRequest::Directory {
                cluster: self.cluster.clone(),
            })
            .await?
        {
            PmReply::Directory(d) => Ok(d),
            _ => UnavailableSnafu.fail(),
        }
    }

    /// Fetch the full controller [`control::ControlView`] (term + catalog snapshot) from PM.
    pub async fn view(&self) -> Result<control::ControlView> {
        match self.call(PmRequest::View).await? {
            PmReply::View(v) => Ok(v),
            _ => UnavailableSnafu.fail(),
        }
    }

    /// Forward an ephemeral session-scoped PS liveness/capacity report to the PM leader.
    pub async fn heartbeat(&self, report: control::PsHeartbeat) -> Result<u64> {
        match self
            .call(PmRequest::Heartbeat {
                cluster: self.cluster.clone(),
                report,
            })
            .await?
        {
            PmReply::HeartbeatAck { term } => Ok(term),
            _ => UnavailableSnafu.fail(),
        }
    }

    /// Publish one PS-originated control-plane [`Command`] (`Ready`/`Release`/`Claim`/`RecordWalFence`).
    pub async fn publish(&self, command: Command) -> Result<std::result::Result<u64, Rejection>> {
        match self
            .call(PmRequest::Publish {
                cluster: self.cluster.clone(),
                command,
            })
            .await?
        {
            PmReply::Outcome(outcome) => Ok(outcome),
            _ => UnavailableSnafu.fail(),
        }
    }

    /// Execute one administrative PM control [`Command`] (such as `BeginMove`, `BeginFailover`,
    /// `ConfirmIsolation`, or `Assign`) over the lifecycle listener.
    pub async fn execute(&self, command: Command) -> Result<std::result::Result<u64, Rejection>> {
        match self.call(PmRequest::Execute(command)).await? {
            PmReply::Outcome(outcome) => Ok(outcome),
            _ => UnavailableSnafu.fail(),
        }
    }

    /// Retry a single intent against fresh controller terms and catalog revisions.
    /// The predicate reconciles a lost acknowledgement without resubmitting a
    /// superseded claim, readiness message or release.
    pub async fn reconcile(
        &self,
        change: Change,
        applied: impl Fn(&Directory) -> Result<bool>,
    ) -> Result<()> {
        let mut request = Uuid::new_v4();
        let mut previous = None;
        for _ in 0..8 {
            let d = self.directory().await?;
            if applied(&d)? {
                return Ok(());
            }
            if previous.is_some_and(|revision| revision != d.map.revision) {
                request = Uuid::new_v4();
            }
            previous = Some(d.map.revision);
            let command = Command {
                term: d.term,
                expected_revision: d.map.revision,
                request,
                change: change.clone(),
            };
            match self
                .call(PmRequest::Publish {
                    cluster: self.cluster.clone(),
                    command,
                })
                .await
            {
                Ok(PmReply::Outcome(Ok(_))) => return Ok(()),
                Ok(PmReply::Outcome(Err(Rejection::StaleRevision | Rejection::StaleTerm)))
                | Err(Error::Unavailable { .. }) => continue,
                _ => return StaleRouteSnafu.fail(),
            }
        }
        UnavailableSnafu.fail()
    }
}
