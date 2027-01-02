use crate::broker::mysql as broker_mysql;
use crate::{Catalog, Command, LeaseLostSnafu, NotLeaderSnafu, Outcome, Peer, Result, View};
use partition_api::broker::{BrokerMutateRequest, BrokerPolicy, BrokerQuery, BrokerReply};
use sqlx::{MySqlPool, mysql::MySqlPoolOptions};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;
use uuid::Uuid;

pub struct Store {
    pool: MySqlPool,
    renewal_pool: MySqlPool,
    candidate: Uuid,
    lease: Duration,
    remote: Mutex<Option<(Instant, Peer)>>,
    renew: JoinHandle<()>,
}

async fn campaign(pool: &MySqlPool, id: Uuid, peer: &Peer, lease: Duration) -> Result<()> {
    // A restarted process has a new nonce. Even the same candidate must bump
    // the term when reacquiring an expired lease. All times come from MySQL.
    sqlx::query(
        "UPDATE partition_manager SET term=term+IF(lease_until<=NOW(6),1,0),
        node_id=?,peer_addr=?,candidate=?, lease_until=TIMESTAMPADD(MICROSECOND,?,NOW(6))
        WHERE singleton=1 AND (candidate=? OR lease_until<=NOW(6))",
    )
    .bind(peer.id)
    .bind(&peer.addr)
    .bind(id.as_bytes().as_slice())
    .bind(lease.as_micros() as i64)
    .bind(id.as_bytes().as_slice())
    .execute(pool)
    .await?;
    Ok(())
}

impl Store {
    pub async fn start(
        cluster: String,
        url: &str,
        max_connections: u32,
        peer: Peer,
        lease: Duration,
        policy: BrokerPolicy,
    ) -> Result<Self> {
        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections.max(2))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(url)
            .await?;

        // Reserve a dedicated connection for `campaign` so worker load cannot starve renewal.
        let renewal_pool = MySqlPoolOptions::new()
            .max_connections(1)
            .connect(url)
            .await?;

        let default_catalog = serde_json::to_vec(&Catalog::default())?;
        broker_mysql::initialize_schema(&pool, &cluster, &policy, &default_catalog).await?;

        let candidate = Uuid::new_v4();
        campaign(&renewal_pool, candidate, &peer, lease).await?;
        let db = renewal_pool.clone();
        let renew = tokio::spawn(async move {
            loop {
                tokio::time::sleep(lease / 3).await;
                if let Err(err) = campaign(&db, candidate, &peer, lease).await {
                    eprintln!("PM election failed: {err}");
                }
            }
        });
        Ok(Self {
            pool,
            renewal_pool,
            candidate,
            lease,
            remote: Mutex::default(),
            renew,
        })
    }

    pub fn invalidate(&self) {
        *self.remote.lock().unwrap() = None;
    }

    /// The cache never grants local authority. The SQL operation itself must
    /// still check this process nonce and the database-time lease.
    pub async fn leader(&self, fresh: bool) -> Result<Option<Peer>> {
        if !fresh
            && let Some((since, peer)) = &*self.remote.lock().unwrap()
            && since.elapsed() < Duration::from_millis(200)
        {
            return Ok(Some(peer.clone()));
        }
        let start = Instant::now();
        let row: Option<(u64, String, Vec<u8>)> = sqlx::query_as(
            "SELECT node_id,peer_addr,candidate FROM partition_manager WHERE singleton=1 AND lease_until>NOW(6)",
        )
        .fetch_optional(&self.pool)
        .await?;
        let Some((id, addr, nonce)) = row else {
            self.invalidate();
            return Ok(None);
        };
        let peer = Peer { id, addr };
        *self.remote.lock().unwrap() =
            (nonce != self.candidate.as_bytes()).then(|| (start, peer.clone()));
        Ok(Some(peer))
    }

    pub async fn view(&self) -> Result<View> {
        let (term, raw): (u64, Vec<u8>) = sqlx::query_as(
            "SELECT term,catalog FROM partition_manager
            WHERE singleton=1 AND candidate=? AND lease_until>NOW(6)",
        )
        .bind(self.candidate.as_bytes().as_slice())
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| NotLeaderSnafu.build())?;
        Ok(View {
            term,
            catalog: serde_json::from_slice(&raw)?,
        })
    }

    pub async fn execute(&self, cmd: Command) -> Result<Outcome> {
        let mut tx = self.pool.begin().await?;
        let (term, raw): (u64, Vec<u8>) = sqlx::query_as(
            "SELECT term,catalog FROM partition_manager
            WHERE singleton=1 AND candidate=? AND lease_until>NOW(6) FOR UPDATE",
        )
        .bind(self.candidate.as_bytes().as_slice())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| NotLeaderSnafu.build())?;
        let mut catalog: Catalog = serde_json::from_slice(&raw)?;
        let before = catalog.map.revision;
        let outcome = catalog.apply(cmd, term);
        if before != catalog.map.revision {
            let written = sqlx::query(
                "UPDATE partition_manager SET catalog=? WHERE singleton=1
                AND candidate=? AND term=? AND lease_until>NOW(6)",
            )
            .bind(serde_json::to_vec(&catalog)?)
            .bind(self.candidate.as_bytes().as_slice())
            .bind(term)
            .execute(&mut *tx)
            .await?;
            if written.rows_affected() != 1 {
                return LeaseLostSnafu.fail();
            }
        }
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn broker_query(&self, query: &BrokerQuery) -> Result<BrokerReply> {
        broker_mysql::execute_query(&self.pool, self.candidate, self.lease, query).await
    }

    pub async fn broker_mutate(
        &self,
        cluster: &str,
        req: &BrokerMutateRequest,
    ) -> Result<BrokerReply> {
        broker_mysql::execute_mutation(&self.pool, self.candidate, cluster, self.lease, req).await
    }

    pub async fn stop(&self) -> Result<()> {
        self.renew.abort();
        self.renewal_pool.close().await;
        self.pool.close().await;
        Ok(())
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        self.renew.abort();
    }
}
