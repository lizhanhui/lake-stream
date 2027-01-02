use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures_util::{Stream, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, OptionalSend, Snapshot, StoredMembership};
use partition_api::broker::{BrokerPolicy, BrokerReply, BrokerResult};
use rocksdb::WriteBatch;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use super::snapshot::{
    CURRENT_POINTER_FILE, KEY_INSTALLING_SNAPSHOT, PublishedSnapshotRecord, SnapshotHandle,
    SnapshotManifestHeader, apply_verified_snapshot_to_db, prune_old_snapshots,
    verify_snapshot_file, write_current_pointer, write_snapshot_file,
};
use super::{C, log::Disk};
use crate::Catalog;
use crate::broker::rocks as broker_rocks;
use crate::broker::{PmEntry, PmOutcome};
use crate::health::PmMetrics;

const KEY_APPLIED_META: &[u8] = b"meta_applied";
const KEY_CATALOG: &[u8] = b"catalog";
const KEY_LEGACY_STATE: &[u8] = b"state";
const KEY_SNAPSHOT: &[u8] = b"snapshot_pub";

#[derive(Clone, Default, Serialize, Deserialize)]
struct AppliedMeta {
    applied: Option<LogIdOf<C>>,
    membership: StoredMembershipOf<C>,
}

#[derive(Clone)]
pub struct Machine {
    disk: Disk,
    cluster: String,
    local_policy: BrokerPolicy,
    snapshot_dir: PathBuf,
    metrics: Arc<PmMetrics>,
    gate: Arc<Mutex<()>>,
    snapshot_publish_lock: Arc<std::sync::Mutex<()>>,
    install_epoch: Arc<AtomicU64>,
}

impl Machine {
    pub fn new(
        disk: Disk,
        cluster: String,
        local_policy: BrokerPolicy,
        snapshot_dir: PathBuf,
        metrics: Arc<PmMetrics>,
    ) -> io::Result<Self> {
        fs::create_dir_all(&snapshot_dir)?;
        // Crash recovery: if a previous process crashed mid-`install_snapshot`, replay the
        // persisted verified snapshot idempotently before OpenRaft reads `applied_state()`.
        if let Some(marker) = disk
            .0
            .get(KEY_INSTALLING_SNAPSHOT)
            .map_err(io::Error::other)?
        {
            let marker_name = String::from_utf8_lossy(&marker).trim().to_string();
            let snap_path = if !marker_name.is_empty() && snapshot_dir.join(&marker_name).exists() {
                snapshot_dir.join(&marker_name)
            } else {
                let current_name = fs::read_to_string(snapshot_dir.join(CURRENT_POINTER_FILE))?
                    .trim()
                    .to_string();
                snapshot_dir.join(current_name)
            };
            apply_verified_snapshot_to_db(
                &disk.0,
                &snap_path,
                &cluster,
                KEY_APPLIED_META,
                KEY_CATALOG,
                KEY_LEGACY_STATE,
                KEY_SNAPSHOT,
                None,
            )?;
        }

        Ok(Self {
            disk,
            cluster,
            local_policy,
            snapshot_dir,
            metrics,
            gate: Arc::default(),
            snapshot_publish_lock: Arc::new(std::sync::Mutex::new(())),
            install_epoch: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Validate persisted `BrokerPolicy` (if already present in RocksDB) against local config.
    pub fn check_persisted_policy(&self) -> io::Result<bool> {
        if let Some(existing) = broker_rocks::read_policy(&self.disk.0)?
            && existing.policy != self.local_policy
        {
            self.metrics.policy_mismatch.store(true, Ordering::Release);
            return Ok(false);
        }
        Ok(true)
    }

    fn read_applied_meta(&self) -> io::Result<AppliedMeta> {
        Ok(self
            .disk
            .read::<AppliedMeta>(KEY_APPLIED_META)?
            .unwrap_or_default())
    }

    pub fn catalog(&self) -> io::Result<Catalog> {
        Ok(self.disk.read::<Catalog>(KEY_CATALOG)?.unwrap_or_default())
    }
}

impl RaftSnapshotBuilder<C> for Machine {
    type SnapshotData = SnapshotHandle;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<C, SnapshotHandle>> {
        // Capture point-in-time RocksDB view under the apply gate, then release the gate
        // before streaming records to disk so normal applies are not blocked.
        let (applied_meta, catalog, build_install_epoch) = {
            let _guard = self.gate.lock().await;
            self.disk.flush_wal().await?;
            let applied_meta = self.read_applied_meta()?;
            let catalog = self.catalog()?;
            let epoch = self.install_epoch.load(Ordering::Acquire);
            (applied_meta, catalog, epoch)
        };

        let snapshot_id = Uuid::new_v4().to_string();
        let header = SnapshotManifestHeader {
            cluster: self.cluster.clone(),
            snapshot_id: snapshot_id.clone(),
            applied: applied_meta.applied,
            membership: applied_meta.membership.clone(),
        };
        let meta = SnapshotMetaOf::<C> {
            last_log_id: applied_meta.applied,
            last_membership: applied_meta.membership,
        };

        let db = self.disk.0.clone();
        let snap_dir = self.snapshot_dir.clone();
        let header_bg = header.clone();
        let catalog_bg = catalog.clone();
        let (tmp_path, byte_len, sha256) = tokio::task::spawn_blocking(move || {
            let rocks_snap = db.snapshot();
            write_snapshot_file(&snap_dir, &header_bg, &catalog_bg, &rocks_snap)
        })
        .await
        .map_err(io::Error::other)??;

        let idx = meta.last_log_id.map_or(0, |l| l.index);
        let filename = format!("snap-{idx:020}-{snapshot_id}.bin");
        let final_path = self.snapshot_dir.join(&filename);
        let pub_rec = PublishedSnapshotRecord {
            meta: meta.clone(),
            filename: filename.clone(),
            snapshot_id: snapshot_id.clone(),
            byte_len,
            sha256,
        };

        let superseded = {
            let _pub_guard = self.snapshot_publish_lock.lock().unwrap();
            if self.install_epoch.load(Ordering::Acquire) != build_install_epoch {
                let _ = fs::remove_file(&tmp_path);
                true
            } else {
                fs::rename(&tmp_path, &final_path)?;
                write_current_pointer(&self.snapshot_dir, &filename)?;
                prune_old_snapshots(&self.snapshot_dir, &filename);
                false
            }
        };

        if superseded {
            return Err(io::Error::other(
                "snapshot build superseded by newer install_snapshot",
            ));
        }

        self.disk.put(KEY_SNAPSHOT, &pub_rec).await?;
        Ok(Snapshot {
            meta,
            snapshot: SnapshotHandle {
                path: final_path,
                snapshot_id,
                byte_len,
                sha256,
            },
        })
    }
}

impl RaftStateMachine<C> for Machine {
    type SnapshotData = SnapshotHandle;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogIdOf<C>>, StoredMembershipOf<C>)> {
        let meta = self.read_applied_meta()?;
        Ok((meta.applied, meta.membership))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<C>>> + Unpin + OptionalSend,
    {
        let _guard = self.gate.lock().await;
        let mut meta = self.read_applied_meta()?;
        let mut catalog: Option<Catalog> = None;
        let mut replies = Vec::new();
        let mut wrote_any = false;

        while let Some((entry, responder)) = entries.try_next().await? {
            let id = entry.log_id();
            let term = id.committed_leader_id().term;
            let mut batch = WriteBatch::default();

            let response = match entry.payload {
                EntryPayload::Normal(PmEntry::Placement(cmd)) => {
                    let cat = match &mut catalog {
                        Some(c) => c,
                        None => catalog.insert(self.catalog()?),
                    };
                    let before = cat.map.revision;
                    let outcome = cat.apply(cmd, term);
                    if before != cat.map.revision {
                        batch.put(KEY_CATALOG, serde_json::to_vec(cat)?);
                    }
                    PmOutcome::Placement(outcome)
                }
                EntryPayload::Normal(PmEntry::Broker(broker_cmd)) => {
                    let (reply, mismatch) = broker_rocks::apply_command(
                        &self.disk.0,
                        &mut batch,
                        &self.cluster,
                        &self.local_policy,
                        term,
                        broker_cmd,
                    )?;
                    if mismatch {
                        self.metrics.policy_mismatch.store(true, Ordering::Release);
                    }
                    PmOutcome::Broker(reply)
                }
                EntryPayload::Membership(m) => {
                    meta.membership = StoredMembership::new(Some(id), m);
                    let rev = match &catalog {
                        Some(c) => c.map.revision,
                        None => self.catalog()?.map.revision,
                    };
                    PmOutcome::Placement(Ok(rev))
                }
                EntryPayload::Blank => PmOutcome::Broker(BrokerReply::Ok {
                    result: BrokerResult::Ack,
                    replay: false,
                }),
            };

            meta.applied = Some(id);
            batch.put(KEY_APPLIED_META, serde_json::to_vec(&meta)?);
            self.disk.write_nosync(batch).await?;
            wrote_any = true;
            replies.push((responder, response));
        }

        if wrote_any {
            self.disk.flush_wal().await?;
        }
        for (responder, response) in replies {
            if let Some(r) = responder {
                r.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<C>,
        snapshot: SnapshotHandle,
    ) -> io::Result<()> {
        let _guard = self.gate.lock().await;
        let (header, byte_len, sha256) = match verify_snapshot_file(
            &snapshot.path,
            &self.cluster,
            Some(snapshot.byte_len),
            Some(snapshot.sha256),
        ) {
            Ok(v) => v,
            Err(err) => {
                self.metrics
                    .snapshot_install_failures_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
        };
        if header.applied != meta.last_log_id || header.membership != meta.last_membership {
            self.metrics
                .snapshot_install_failures_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(io::Error::other("inconsistent PM snapshot manifest"));
        }

        let idx = meta.last_log_id.map_or(0, |l| l.index);
        let filename = format!("snap-{idx:020}-{}.bin", snapshot.snapshot_id);
        let pinned_path = self.snapshot_dir.join(&filename);
        if snapshot.path != pinned_path && fs::rename(&snapshot.path, &pinned_path).is_err() {
            fs::copy(&snapshot.path, &pinned_path)?;
            let f = fs::File::open(&pinned_path)?;
            f.sync_all()?;
        }

        // Persist install marker durably BEFORE clearing or importing RocksDB keys.
        let mut marker_batch = WriteBatch::default();
        marker_batch.put(KEY_INSTALLING_SNAPSHOT, filename.as_bytes());
        self.disk.write(marker_batch).await?;

        let pub_rec = PublishedSnapshotRecord {
            meta: meta.clone(),
            filename: filename.clone(),
            snapshot_id: snapshot.snapshot_id.clone(),
            byte_len,
            sha256,
        };

        let db = self.disk.0.clone();
        let cluster = self.cluster.clone();
        let path_bg = pinned_path.clone();
        let pub_bg = pub_rec.clone();
        let install_res = tokio::task::spawn_blocking(move || {
            apply_verified_snapshot_to_db(
                &db,
                &path_bg,
                &cluster,
                KEY_APPLIED_META,
                KEY_CATALOG,
                KEY_LEGACY_STATE,
                KEY_SNAPSHOT,
                Some(&pub_bg),
            )
        })
        .await
        .map_err(io::Error::other)?;

        if let Err(err) = install_res {
            self.metrics
                .snapshot_install_failures_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(err);
        }

        {
            let _pub_guard = self.snapshot_publish_lock.lock().unwrap();
            self.install_epoch.fetch_add(1, Ordering::AcqRel);
            write_current_pointer(&self.snapshot_dir, &filename)?;
            prune_old_snapshots(&self.snapshot_dir, &filename);
        }

        let _ = self.check_persisted_policy()?;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<C, SnapshotHandle>>> {
        let Some(rec) = self.disk.read::<PublishedSnapshotRecord>(KEY_SNAPSHOT)? else {
            return Ok(None);
        };
        let path = self.snapshot_dir.join(&rec.filename);
        if !path.exists() {
            return Ok(None);
        }
        Ok(Some(Snapshot {
            meta: rec.meta,
            snapshot: SnapshotHandle {
                path,
                snapshot_id: rec.snapshot_id,
                byte_len: rec.byte_len,
                sha256: rec.sha256,
            },
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Change, Command, PartitionSpec, Server};
    use partition_api::{PartitionId, RangePartition, TableId};
    use uuid::Uuid;

    #[tokio::test]
    async fn snapshot_preserves_pending_assignment_and_retry_result_and_recovers_torn_install() {
        let dir = tempfile::tempdir().unwrap();
        let open = |name: &str| {
            let base = dir.path().join(name);
            Machine::new(
                Disk(Arc::new(rocksdb::DB::open_default(&base).unwrap())),
                "test".into(),
                BrokerPolicy::default(),
                base.join("snapshots"),
                Arc::new(PmMetrics::default()),
            )
            .unwrap()
        };
        let mut source = open("source");
        let mut catalog = Catalog::default();
        let table = TableId(1);
        let partition = PartitionId(11);
        let incarnation = Uuid::new_v4();
        let changes = [
            Change::Bootstrap {
                table,
                partitions: vec![PartitionSpec {
                    range: RangePartition {
                        id: partition,
                        table,
                        lower: None,
                        upper: None,
                    },
                    generation: Uuid::new_v4(),
                    binding: "s3://test/11".into(),
                    managed_failover: false,
                }],
            },
            Change::Register(Server {
                id: 9,
                incarnation,
                endpoint: "127.0.0.1:8801".into(),
            }),
            Change::Assign {
                partition,
                expected_epoch: 0,
                server_id: 9,
                incarnation,
            },
        ];
        let mut commands = vec![];
        for change in changes {
            let cmd = Command {
                change,
                term: 1,
                request: Uuid::new_v4(),
                expected_revision: catalog.map.revision,
            };
            catalog.apply(cmd.clone(), 1).unwrap();
            commands.push(cmd);
        }
        source.disk.put(KEY_CATALOG, &catalog).await.unwrap();
        // Also populate >8 MiB of broker B/ records to verify streaming snapshot handles >8 MiB!
        let mut big_batch = WriteBatch::default();
        let blob = vec![0x5Au8; 64 * 1024];
        for i in 0u32..140 {
            let k = format!("B/test_big/{i:06}");
            big_batch.put(k.as_bytes(), &blob);
        }
        source.disk.write(big_batch).await.unwrap();

        let snapshot = source.build_snapshot().await.unwrap();
        assert!(
            snapshot.snapshot.byte_len > 8 * 1024 * 1024,
            "snapshot must exceed 8 MiB frame limit ({} bytes)",
            snapshot.snapshot.byte_len
        );

        let mut target = open("target");
        // Seed a stale B/ key that is NOT in the snapshot; install must wipe it.
        target
            .disk
            .put(b"B/stale_orphan_key", &123u64)
            .await
            .unwrap();
        target
            .install_snapshot(&snapshot.meta, snapshot.snapshot.clone())
            .await
            .unwrap();
        assert!(target.disk.0.get(b"B/stale_orphan_key").unwrap().is_none());
        assert_eq!(
            target.disk.0.get(b"B/test_big/000139").unwrap().unwrap(),
            blob
        );

        // Simulate a torn crash during install_snapshot: leave KEY_INSTALLING_SNAPSHOT set and corrupt catalog!
        let current_snap = target.get_current_snapshot().await.unwrap().unwrap();
        let snap_filename = current_snap
            .snapshot
            .path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_string();
        let mut torn = WriteBatch::default();
        torn.put(KEY_INSTALLING_SNAPSHOT, snap_filename.as_bytes());
        torn.delete(KEY_CATALOG);
        torn.put(b"B/torn_partial_garbage", b"garbage");
        target.disk.write(torn).await.unwrap();
        drop(target);

        // Reopen target -> Machine::new must automatically recover from KEY_INSTALLING_SNAPSHOT!
        let mut restored = open("target");
        assert!(
            restored
                .disk
                .0
                .get(KEY_INSTALLING_SNAPSHOT)
                .unwrap()
                .is_none()
        );
        assert!(
            restored
                .disk
                .0
                .get(b"B/torn_partial_garbage")
                .unwrap()
                .is_none()
        );
        let mut restored_cat = restored.catalog().unwrap();
        assert_eq!(restored_cat, catalog);
        assert!(restored.get_current_snapshot().await.unwrap().is_some());

        let mut retry = commands.pop().unwrap();
        retry.term = 2;
        assert_eq!(restored_cat.apply(retry, 2), Ok(3));
        assert_eq!(restored_cat.pending[&11].assignment.epoch, 1);
        assert!(restored_cat.map.routes.is_empty());
    }
}
