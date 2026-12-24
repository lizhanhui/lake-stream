use super::{C, log::Disk};
use crate::Catalog;
use futures_util::{Stream, TryStreamExt};
use openraft::{
    EntryPayload, OptionalSend, Snapshot, StoredMembership,
    entry::RaftEntry,
    storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine},
    type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf},
};
use rocksdb::WriteBatch;
use serde::{Deserialize, Serialize};
use std::{io, sync::Arc};
use tokio::sync::Mutex;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Image {
    applied: Option<LogIdOf<C>>,
    membership: StoredMembershipOf<C>,
    pub catalog: Catalog,
}
#[derive(Clone)]
pub struct Machine {
    disk: Disk,
    gate: Arc<Mutex<()>>,
}
impl Machine {
    pub fn new(disk: Disk) -> Self {
        Self {
            disk,
            gate: Arc::default(),
        }
    }
    pub fn image(&self) -> io::Result<Image> {
        Ok(self.disk.read(b"state")?.unwrap_or_default())
    }
}
impl RaftSnapshotBuilder<C> for Machine {
    type SnapshotData = Image;
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<C, Image>> {
        let _guard = self.gate.lock().await;
        let snapshot = self.image()?;
        let meta = SnapshotMetaOf::<C> {
            last_log_id: snapshot.applied,
            last_membership: snapshot.membership.clone(),
        };
        self.disk.put(b"snapshot", &(&meta, &snapshot)).await?;
        Ok(Snapshot { meta, snapshot })
    }
}
impl RaftStateMachine<C> for Machine {
    type SnapshotData = Image;
    type SnapshotBuilder = Self;
    async fn applied_state(&mut self) -> io::Result<(Option<LogIdOf<C>>, StoredMembershipOf<C>)> {
        let state = self.image()?;
        Ok((state.applied, state.membership))
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<C>>> + Unpin + OptionalSend,
    {
        let _guard = self.gate.lock().await;
        let mut state = self.image()?;
        let mut replies = vec![];
        while let Some((entry, responder)) = entries.try_next().await? {
            let id = entry.log_id();
            let response = match entry.payload {
                EntryPayload::Normal(cmd) => {
                    state.catalog.apply(cmd, id.committed_leader_id().term)
                }
                EntryPayload::Membership(m) => {
                    state.membership = StoredMembership::new(Some(id), m);
                    Ok(state.catalog.map.revision)
                }
                EntryPayload::Blank => Ok(state.catalog.map.revision),
            };
            state.applied = Some(id);
            replies.push((responder, response));
        }
        self.disk.put(b"state", &state).await?;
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
        snapshot: Image,
    ) -> io::Result<()> {
        let _guard = self.gate.lock().await;
        if snapshot.applied != meta.last_log_id || snapshot.membership != meta.last_membership {
            return Err(io::Error::other("inconsistent PM snapshot"));
        }
        let mut batch = WriteBatch::default();
        batch.put(b"snapshot", serde_json::to_vec(&(meta, &snapshot))?);
        batch.put(b"state", serde_json::to_vec(&snapshot)?);
        self.disk.write(batch).await
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<C, Image>>> {
        Ok(self
            .disk
            .read(b"snapshot")?
            .map(|(meta, snapshot)| Snapshot { meta, snapshot }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Change, Command, PartitionSpec, Server};
    use partition_api::{PartitionId, RangePartition, TableId};
    use uuid::Uuid;

    #[tokio::test]
    async fn snapshot_preserves_pending_assignment_and_retry_result() {
        let dir = tempfile::tempdir().unwrap();
        let open = |name| {
            Machine::new(Disk(Arc::new(
                rocksdb::DB::open_default(dir.path().join(name)).unwrap(),
            )))
        };
        let mut source = open("source");
        let mut image = Image::default();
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
                expected_revision: image.catalog.map.revision,
            };
            image.catalog.apply(cmd.clone(), 1).unwrap();
            commands.push(cmd);
        }
        source.disk.put(b"state", &image).await.unwrap();
        let snapshot = source.build_snapshot().await.unwrap();
        let mut target = open("target");
        target
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        drop(target);
        let mut restored = open("target");
        let mut state = restored.image().unwrap();
        assert_eq!(state.catalog, image.catalog);
        assert_eq!(
            restored
                .get_current_snapshot()
                .await
                .unwrap()
                .unwrap()
                .snapshot
                .catalog,
            image.catalog
        );
        let mut retry = commands.pop().unwrap();
        retry.term = 2;
        assert_eq!(state.catalog.apply(retry, 2), Ok(3));
        assert_eq!(state.catalog.pending[&11].assignment.epoch, 1);
        assert!(state.catalog.map.routes.is_empty());
    }
}
