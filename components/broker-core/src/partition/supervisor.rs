//! Partition Server grant renewal, load/release orchestration, and fencing supervisor.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use client::ClusterClient;
use partition_client::broker::BrokerPolicy;
use partition_client::control::{
    Change, Directory, Pending, PsHeartbeat, PsRangeState, PsRangeStatus,
};
use partition_client::{Error, Managers, Result, StaleRouteSnafu, invalid};
use partition_server::{GRANT, HostConfig, ManagedOpen, PartitionServer, WalStorageClass};
use tokio::sync::watch;
use uuid::Uuid;

pub(super) struct Supervisor {
    pub(super) pm: Managers,
    pub(super) config: HostConfig,
    pub(super) mqtt_table: u32,
    pub(super) policy: BrokerPolicy,
    pub(super) server: Arc<PartitionServer>,
    pub(super) cluster: String,
    pub(super) client: Arc<ClusterClient>,
    pub(super) session: Uuid,
    pub(super) draining: Arc<AtomicBool>,
    pub(super) rpc_stop: watch::Sender<bool>,
    /// Actively loading `(partition_id -> (epoch, operation))`.
    pub(super) loading_ranges: StdMutex<BTreeMap<u64, (u64, Uuid)>>,
    /// Keep failures visible to PM until it supersedes the operation.
    pub(super) failed_loads: StdMutex<BTreeMap<u64, PsRangeStatus>>,
}

impl Supervisor {
    fn mine(&self, p: &Pending) -> bool {
        p.assignment.server_id == self.config.server.id
            && p.assignment.incarnation == self.config.server.incarnation
    }

    // Enforce durability agreement with PM placement policy:
    // - Original MQTT state table (`mqtt_table`): allows weaker development WAL.
    // - Configured PS-KV offload tables (`mqtt_routes`, `kafka_group_payloads`): always require
    //   `JournalS3`; production (`offload_dev_rf == 0`) requires RF >= 3, while isolated dev
    //   (`offload_dev_rf` in 1..=2) permits exact matching RF strictly for those two table IDs.
    // - All other tables (e.g., SQS table 20): require `JournalS3 | S3` with RF >= 3.
    fn check_durability(&self, p: &Pending) -> Result<()> {
        check_table_durability(
            p.assignment.range.table.0,
            self.mqtt_table,
            &self.policy,
            self.config.storage_class,
            self.config.replication_factor,
        )
    }

    fn report_failure(&self, p: &Pending, error: Error) {
        let partition_id = p.assignment.range.id.0;
        let mut failed = self.failed_loads.lock().unwrap();
        if failed
            .get(&partition_id)
            .is_some_and(|f| f.operation == Some(p.operation))
        {
            return;
        }
        log::error!("partition load {} failed: {error}", p.operation);
        let state = match error {
            Error::Corrupt { .. } => PsRangeState::Blocked,
            _ => PsRangeState::Failed,
        };
        let report = PsRangeStatus {
            partition_id,
            epoch: p.assignment.epoch,
            operation: Some(p.operation),
            state,
            error: error.to_string(),
        };
        failed.insert(partition_id, report);
    }

    async fn load(&self, p: &Pending) -> Result<()> {
        let a = &p.assignment;
        let id = a.range.id.0;
        let session = self.session;
        let claimed = Pending {
            session: Some(session),
            ..p.clone()
        };
        let check = |d: &Directory| {
            d.map.servers.get(&a.server_id) == Some(&self.config.server)
                && d.pending.get(&id) == Some(&claimed)
        };
        let claim = Change::Claim {
            partition: a.range.id,
            operation: p.operation,
            session,
            incarnation: a.incarnation,
        };
        // Only this job can resolve an uncertain Claim. Never start another job
        // from a directory entry that is already claimed, even by this session.
        let d = loop {
            let result = self
                .pm
                .reconcile(claim.clone(), |d| {
                    if check(d) {
                        Ok(true)
                    } else if d.pending.get(&id) == Some(p)
                        && !self.draining.load(Ordering::Acquire)
                    {
                        Ok(false)
                    } else {
                        StaleRouteSnafu.fail()
                    }
                })
                .await;
            if !matches!(result, Ok(()) | Err(Error::Unavailable { .. })) {
                result?;
            }
            match self.pm.directory().await {
                Ok(d) if check(&d) => break d,
                Ok(d) if d.pending.get(&id) != Some(p) => return StaleRouteSnafu.fail(),
                Ok(_) | Err(Error::Unavailable { .. })
                    if !self.draining.load(Ordering::Acquire) =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Ok(_) => return StaleRouteSnafu.fail(),
                Err(e) => return Err(e),
            }
        };
        // A confirmed creator must finish provisioning even on graceful drain.
        // Its successor can only recover an existing generation, never create it.
        let spec_managed = d
            .map
            .tables
            .get(&a.range.table.0)
            .and_then(|t| {
                t.iter()
                    .find(|s| s.range == a.range && s.generation == a.generation)
            })
            .is_some_and(|s| s.managed_failover);
        let recovery_floor = d.recovery_floors.get(&id).copied().unwrap_or(0);
        let managed = if spec_managed || p.fencing {
            let pre_fenced = if a.epoch > 1 {
                let fence = self
                    .config
                    .fence_wal(
                        &d.map,
                        a,
                        &self.cluster,
                        self.client.clone(),
                        p.writer_token,
                        recovery_floor,
                    )
                    .await?;
                let record_fence = Change::RecordWalFence {
                    partition: a.range.id,
                    operation: p.operation,
                    session,
                    fence: fence.clone(),
                };
                self.pm
                    .reconcile(record_fence, |dir| {
                        if !check(dir) {
                            return StaleRouteSnafu.fail();
                        }
                        Ok(dir
                            .transfers
                            .get(&id)
                            .and_then(|t| t.wal_fence.as_ref())
                            .is_some_and(|existing| existing == &fence))
                    })
                    .await?;
                let fresh = self.pm.directory().await?;
                if !check(&fresh)
                    || fresh.transfers.get(&id).and_then(|t| t.wal_fence.as_ref()) != Some(&fence)
                    || self.draining.load(Ordering::Acquire)
                {
                    return StaleRouteSnafu.fail();
                }
                Some(fence)
            } else {
                None
            };
            Some(ManagedOpen {
                writer_token: p.writer_token,
                recovery_floor,
                pre_fenced,
            })
        } else {
            None
        };
        let loaded = self
            .config
            .load_managed(
                &d.map,
                a.clone(),
                &self.cluster,
                self.client.clone(),
                managed,
            )
            .await?;
        let ready = Change::Ready {
            partition: a.range.id,
            epoch: a.epoch,
            server_id: a.server_id,
            incarnation: a.incarnation,
            session,
            operation: p.operation,
            recovery: loaded.recovery.clone(),
        };
        let granted = |d: &Directory| {
            d.map.servers.get(&a.server_id) == Some(&self.config.server)
                && d.map.routes.get(&id) == Some(a)
                && d.sessions.get(&id) == Some(&session)
        };
        let grant = || async {
            self.pm
                .reconcile(ready.clone(), |d| {
                    if granted(d) {
                        Ok(true)
                    } else if check(d) {
                        Ok(false)
                    } else {
                        StaleRouteSnafu.fail()
                    }
                })
                .await?;
            let start = Instant::now();
            if !granted(&self.pm.directory().await?) {
                return StaleRouteSnafu.fail();
            }
            Ok(start + GRANT)
        };
        // A committed Ready removes the pending entry. Keep the inactive
        // writer until a fresh authoritative read proves or rejects this exact grant.
        let result = loop {
            if self.draining.load(Ordering::Acquire) {
                break StaleRouteSnafu.fail();
            }
            match grant().await {
                Err(Error::Unavailable { .. }) if !self.draining.load(Ordering::Acquire) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                result => break result,
            }
        };
        match result {
            Ok(until) if !self.draining.load(Ordering::Acquire) => {
                self.server.activate(loaded, until).await
            }
            Ok(_) => {
                loaded.store.close().await?;
                StaleRouteSnafu.fail()
            }
            Err(e) => {
                loaded.store.close().await?;
                Err(e)
            }
        }
    }

    async fn release(
        &self,
        a: &partition_client::Assignment,
        operation: Uuid,
        revision: u64,
    ) -> Result<()> {
        let action = Change::Release {
            partition: a.range.id,
            operation,
            session: self.session,
            revision,
        };
        self.pm
            .reconcile(action, |d| {
                let movement = d
                    .transfers
                    .get(&a.range.id.0)
                    .ok_or_else(|| StaleRouteSnafu.build())?;
                if movement.operation != operation
                    || movement.source != *a
                    || movement.source_session != self.session
                {
                    return StaleRouteSnafu.fail();
                }
                Ok(movement.exclusion.is_some())
            })
            .await
    }

    pub(super) async fn send_heartbeat(&self) -> Result<u64> {
        let hosted = self.server.hosted_status();
        let hosted_ranges = hosted.len() as u32;
        let mut ranges: Vec<PsRangeStatus> = hosted
            .into_iter()
            .map(|(partition_id, epoch)| PsRangeStatus {
                partition_id,
                epoch,
                operation: None,
                state: PsRangeState::Serving,
                error: String::new(),
            })
            .collect();
        for (&partition_id, &(epoch, op)) in self.loading_ranges.lock().unwrap().iter() {
            ranges.push(PsRangeStatus {
                partition_id,
                epoch,
                operation: Some(op),
                state: PsRangeState::Loading,
                error: String::new(),
            });
        }
        ranges.extend(self.failed_loads.lock().unwrap().values().cloned());
        let capacity_ranges = if self.config.capacity_ranges == 0 {
            64
        } else {
            self.config.capacity_ranges
        };
        let draining = self.draining.load(Ordering::Acquire);
        let report = PsHeartbeat {
            server_id: self.config.server.id,
            incarnation: self.config.server.incarnation,
            session: self.session,
            endpoint: self.config.server.endpoint.clone(),
            ready: !draining,
            draining,
            failure_domain: self.config.failure_domain.clone(),
            storage_class: self.config.storage_class.as_storage_class().as_u8(),
            replication_factor: self.config.replication_factor,
            capacity_ranges,
            hosted_ranges,
            supports_managed_failover: true,
            ranges,
        };
        self.pm.heartbeat(report).await
    }

    /// Keep renewal independent of slow storage work. Only successfully closed
    /// stores are eligible to report release. Never re-open an expired grant.
    pub(super) async fn run(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        mut fenced: watch::Receiver<bool>,
    ) {
        let mut jobs = tokio::task::JoinSet::new();
        let mut retired = BTreeMap::new();
        let mut loading = BTreeSet::new();
        let mut releasing = BTreeSet::new();
        let mut flushing = false;
        let mut last_l0_flush = Instant::now();
        let l0_flush_interval = (self.config.l0_flush_interval_secs > 0)
            .then(|| Duration::from_secs(self.config.l0_flush_interval_secs));
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if *fenced.borrow() {
                self.handle_fenced(&mut jobs).await;
                return;
            }
            tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        break;
                    }
                    continue;
                }
                _ = fenced.changed() => {
                    if *fenced.borrow() {
                        self.handle_fenced(&mut jobs).await;
                        return;
                    }
                    continue;
                }
                _ = tick.tick() => {}
            }
            while let Some(done) = jobs.try_join_next() {
                match done {
                    Ok(Work::Drained(a, revision)) => {
                        retired.insert(a.range.id.0, (a, revision));
                    }
                    Ok(Work::Released(id)) => {
                        releasing.remove(&id);
                    }
                    Ok(Work::Loaded(id)) => {
                        loading.remove(&id);
                    }
                    Ok(Work::Flushed) => {
                        flushing = false;
                    }
                    Ok(Work::Failed) => {}
                    Err(e) => log::error!("partition lifecycle task failed: {e}"),
                }
            }
            let draining = self.draining.load(Ordering::Acquire);
            if !draining
                && !flushing
                && let Some(interval) = l0_flush_interval
                && last_l0_flush.elapsed() >= interval
            {
                flushing = true;
                last_l0_flush = Instant::now();
                let server = self.server.clone();
                jobs.spawn(async move {
                    let _ = server.flush_dirty_memtables().await;
                    Work::Flushed
                });
            }
            let _ = tokio::time::timeout(Duration::from_secs(1), self.send_heartbeat()).await;
            let start = Instant::now();
            let snapshot = tokio::time::timeout(Duration::from_secs(2), self.pm.directory())
                .await
                .ok()
                .and_then(Result::ok);
            if *fenced.borrow() {
                self.handle_fenced(&mut jobs).await;
                return;
            }
            for retiring in self
                .server
                .renew(self.session, snapshot.as_ref().map(|d| (d, start)))
            {
                jobs.spawn(async move {
                    match retiring.drain().await {
                        Ok((a, revision)) => Work::Drained(a, revision),
                        Err(e) => {
                            log::error!("partition close failed, withholding release: {e}");
                            Work::Failed
                        }
                    }
                });
            }
            let Some(d) = snapshot else {
                continue;
            };
            // Prune resolved failed-load notices once PM has moved past that operation.
            self.failed_loads.lock().unwrap().retain(|pid, failure| {
                d.pending.get(pid).is_some_and(|p| {
                    Some(p.operation) == failure.operation
                        && p.session.is_none_or(|s| s == self.session)
                })
            });
            for (&id, (a, revision)) in &retired {
                let Some(m) = d.transfers.get(&id) else {
                    continue;
                };
                if m.source != *a
                    || m.source_session != self.session
                    || m.exclusion.is_some()
                    || !releasing.insert(id)
                {
                    continue;
                }
                let (this, a, revision, op) = (self.clone(), a.clone(), *revision, m.operation);
                jobs.spawn(async move {
                    if let Err(e) = this.release(&a, op, revision).await {
                        log::warn!("range {id} release: {e}");
                    }
                    Work::Released(id)
                });
            }
            if draining {
                continue;
            }
            for p in d.pending.values() {
                let pid = p.assignment.range.id.0;
                let epoch = p.assignment.epoch;
                let op = p.operation;
                if !self.mine(p)
                    || p.session.is_some()
                    || self.server.contains(pid)
                    || loading.contains(&pid)
                {
                    continue;
                }
                // A rejected destination must not claim a writer or consume a load slot.
                if let Err(e) = self.check_durability(p) {
                    self.report_failure(p, e);
                    continue;
                }
                if loading.len() >= 2 {
                    break;
                }
                loading.insert(pid);
                self.failed_loads.lock().unwrap().remove(&pid);
                self.loading_ranges.lock().unwrap().insert(pid, (epoch, op));
                let (this, p) = (self.clone(), p.clone());
                jobs.spawn(async move {
                    let res = this.load(&p).await;
                    this.loading_ranges.lock().unwrap().remove(&pid);
                    if let Err(e) = res {
                        this.report_failure(&p, e);
                    }
                    Work::Loaded(pid)
                });
            }
        }
        // Do not cancel an in-progress writer close or manifest claim.
        while jobs.join_next().await.is_some() {}
    }

    async fn handle_fenced(&self, jobs: &mut tokio::task::JoinSet<Work>) {
        self.draining.store(true, Ordering::Release);
        let _ = self.rpc_stop.send(true);
        let _ = tokio::time::timeout(Duration::from_millis(500), self.send_heartbeat()).await;
        for retiring in self.server.retire_all() {
            jobs.spawn(async move {
                match retiring.drain().await {
                    Ok((a, revision)) => Work::Drained(a, revision),
                    Err(e) => {
                        log::error!("partition close failed on fence, withholding release: {e}");
                        Work::Failed
                    }
                }
            });
        }
        let mut drained = Vec::new();
        while let Some(done) = jobs.join_next().await {
            if let Ok(Work::Drained(a, revision)) = done {
                drained.push((a, revision));
            }
        }
        if !drained.is_empty()
            && let Ok(Ok(d)) =
                tokio::time::timeout(Duration::from_secs(2), self.pm.directory()).await
        {
            for (a, revision) in drained {
                let Some(m) = d.transfers.get(&a.range.id.0) else {
                    continue;
                };
                if m.source == a && m.source_session == self.session && m.exclusion.is_none() {
                    let _ = self.release(&a, m.operation, revision).await;
                }
            }
        }
    }
}

enum Work {
    Drained(partition_client::Assignment, u64),
    Released(u64),
    Loaded(u64),
    Flushed,
    Failed,
}

pub(super) fn check_table_durability(
    table_id: u32,
    mqtt_table: u32,
    policy: &BrokerPolicy,
    storage_class: WalStorageClass,
    replication_factor: u8,
) -> Result<()> {
    if table_id == mqtt_table {
        return Ok(());
    }
    if table_id == policy.mqtt_routes_table_id || table_id == policy.kafka_group_payloads_table_id {
        if storage_class != WalStorageClass::JournalS3 {
            return Err(invalid(
                "PS-KV broker offload tables require JournalS3 WAL storage class",
            ));
        }
        if policy.offload_dev_rf == 0 {
            if replication_factor < 3 {
                return Err(invalid(
                    "production PS-KV broker offload tables require at least three replicas",
                ));
            }
        } else if replication_factor != policy.offload_dev_rf {
            return Err(invalid(
                "PS-KV broker offload table replication_factor must match BrokerPolicy.offload_dev_rf",
            ));
        }
        return Ok(());
    }
    if !matches!(
        storage_class,
        WalStorageClass::JournalS3 | WalStorageClass::S3
    ) || replication_factor < 3
    {
        return Err(invalid(
            "non-MQTT broker ranges require JournalS3 or S3 with at least three replicas",
        ));
    }
    Ok(())
}
