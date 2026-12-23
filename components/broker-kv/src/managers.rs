use crate::{
    control::{Change, Command, ControlReply, Directory, Lookup, Pending, Rejection},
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
    async fn call(&self, req: Lookup) -> Result<ControlReply> {
        if self.endpoints.is_empty() || self.endpoints.len() > 16 || self.cluster.is_empty() {
            return Err(invalid("invalid PM endpoints or cluster"));
        }
        let data = serde_json::to_vec(&req).map_err(|_| invalid("invalid PM request"))?;
        for addr in &self.endpoints {
            let exchange = async {
                let mut io = TcpStream::connect(addr).await.ok()?;
                io.write_u32(data.len() as u32).await.ok()?;
                io.write_all(&data).await.ok()?;
                let len = io.read_u32().await.ok()? as usize;
                if len > 4 * 1024 * 1024 {
                    return None;
                }
                let mut buf = vec![0; len];
                io.read_exact(&mut buf).await.ok()?;
                serde_json::from_slice(&buf).ok()
            };
            if let Ok(Some(reply)) = timeout(Duration::from_millis(750), exchange).await
                && !matches!(reply, ControlReply::Unavailable)
            {
                return Ok(reply);
            }
        }
        Err(Error::Unavailable)
    }
    pub async fn directory(&self) -> Result<Directory> {
        match self
            .call(Lookup::Directory {
                cluster: self.cluster.clone(),
            })
            .await?
        {
            ControlReply::Directory(d) => Ok(d),
            _ => Err(Error::Unavailable),
        }
    }
    /// Concurrent PS starts may advance the global revision. Reconcile the
    /// original pending intent before issuing a command at a new revision.
    pub async fn publish(&self, pending: &Pending) -> Result<()> {
        let a = &pending.assignment;
        for _ in 0..8 {
            let d = self.directory().await?;
            if d.map.routes.get(&a.range.id.0) == Some(a) {
                return Ok(());
            }
            if d.pending.get(&a.range.id.0) != Some(pending) {
                return Err(Error::StaleRoute);
            }
            let command = Command {
                term: d.term,
                expected_revision: d.map.revision,
                request: Uuid::new_v4(),
                change: Change::Ready {
                    partition: a.range.id,
                    epoch: a.epoch,
                    operation: pending.operation,
                    server_id: a.server_id,
                    incarnation: a.incarnation,
                },
            };
            match self
                .call(Lookup::Publish {
                    cluster: self.cluster.clone(),
                    command,
                })
                .await
            {
                Ok(ControlReply::Outcome(Ok(_))) => return Ok(()),
                Ok(ControlReply::Outcome(Err(Rejection::StaleRevision | Rejection::StaleTerm)))
                | Err(Error::Unavailable) => continue,
                _ => return Err(Error::StaleRoute),
            }
        }
        Err(Error::Unavailable)
    }
}
