use crate::{
    control::{
        Change, Command, Directory, Enrollment, PmControlRequest, PmReply, PmRequest, Rejection,
        Server,
    },
    fb_codec::pm,
    *,
};
use serde::Deserialize;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use uuid::Uuid;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Managers {
    pub cluster: String,
    pub endpoints: Vec<String>,
}

#[cfg(test)]
mod tests;

impl Managers {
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
        if self.endpoints.is_empty() || self.endpoints.len() > 16 || self.cluster.is_empty() {
            return Err(invalid("invalid PM endpoints or cluster"));
        }
        // Endpoint failover is for outages, not routine leader discovery. Keep
        // all attempts inside the supervisor's two-second renewal budget.
        let end = rpc::now_ms()? + 2_000;
        for addr in &self.endpoints {
            let now = rpc::now_ms()?;
            let budget_ms = end.saturating_sub(now).min(750);
            if budget_ms == 0 {
                break;
            }
            let data = pm::encode_control_request(&PmControlRequest {
                deadline_ms: Some(now + budget_ms),
                request: request.clone(),
            });
            let exchange = async {
                let mut io = TcpStream::connect(addr).await.ok()?;
                let _ = io.set_nodelay(true);
                io.write_u32(data.len() as u32).await.ok()?;
                io.write_all(&data).await.ok()?;
                let len = io.read_u32().await.ok()? as usize;
                if len == 0 || len > 4 * 1024 * 1024 {
                    return None;
                }
                let mut buf = vec![0; len];
                io.read_exact(&mut buf).await.ok()?;
                pm::decode_control_reply(&buf).ok()
            };
            if let Ok(Some(reply)) = timeout(Duration::from_millis(budget_ms), exchange).await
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
