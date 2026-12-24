use crate::{
    control::{Change, Command, Directory, PmControlRequest, PmReply, PmRequest, Rejection},
    fb_codec::pm,
    *,
};
use serde::Deserialize;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use uuid::Uuid;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Managers {
    pub cluster: String,
    pub endpoints: Vec<String>,
}

impl Managers {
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
