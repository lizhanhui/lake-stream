use std::sync::Arc;
use std::time::{Duration, Instant};

use common::types::StreamId;
use object_store::memory::InMemory;
use partition_client::{PartitionClient, PartitionId, RangePartition, TableId};
use partition_server::PartitionStore;
use slatedb_wal::slatedb::{Db, config::Settings};
use uuid::Uuid;

use super::{ClockSample, Close, DisconnectOutcome, PendingClose};
use crate::index_store::IndexStore;
use crate::session_store::SessionStore;
use crate::store::decisions::{CloseDecision, Decision, deadline, on_takeover, resumable};
use crate::store::{MqttStateStore, SessionLease, SessionLeaseRequest};
use crate::will::WorkState;

async fn mem_store() -> MqttStateStore {
    let db = Db::builder("sessions-kv-tests", Arc::new(InMemory::new()))
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let ps = Arc::new(
        PartitionStore::from_db(
            db,
            RangePartition {
                id: PartitionId(1),
                table: TableId(1),
                lower: None,
                upper: None,
            },
        )
        .await
        .unwrap(),
    );
    let client = PartitionClient::direct(ps);
    MqttStateStore::new(
        SessionStore::new(client.clone(), TableId(1)),
        IndexStore::new(client, TableId(1)),
    )
}

#[test]
fn local_close_cannot_backdate_past_confirmed_death_when_reply_is_slow() {
    let observed = Instant::now();
    let clock = ClockSample {
        sent: observed + Duration::from_millis(100),
        db_ms: 1_100,
        received: observed + Duration::from_millis(200),
    };
    assert_eq!(clock.observation_ms(observed), 900..=1_000);
    let close = PendingClose {
        client_id: "c".into(),
        lease: SessionLease {
            generation: Uuid::new_v4(),
            root_revision: 1,
            session_epoch: 1,
            broker_id: 1,
            incarnation_id: 2,
            conn_id: 3,
            connected: true,
            expiry_secs: 60,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will_id: None,
        },
        observed,
        expiry_secs: 0,
        decision: CloseDecision::Cancel,
        cursors: vec![(StreamId(1), 5)],
    };
    let after_death = Close::Local(&close)
        .effective(&clock, Some(950), 60)
        .unwrap();
    assert_eq!(after_death.closed, 950);
    assert_eq!(after_death.expiry, 60);
    assert_eq!(after_death.decision, CloseDecision::Trigger);
    assert!(after_death.cursors.is_empty());

    let before_death = Close::Local(&close)
        .effective(&clock, Some(1_001), 60)
        .unwrap();
    assert_eq!(before_death.closed, 1_000);
    assert_eq!(before_death.expiry, 0);
    assert_eq!(before_death.decision, CloseDecision::Cancel);
    assert_eq!(before_death.cursors, close.cursors.as_slice());
}

#[test]
fn takeover_before_recovery_uses_confirmed_death_for_both_clocks() {
    for (expiry, delay, present, expected) in [
        (30, 5, true, Decision::Release(6_000)),
        (5, 30, false, Decision::Release(6_000)),
        (30, 30, true, Decision::Cancel),
    ] {
        let mut old = SessionLease {
            generation: Uuid::new_v4(),
            root_revision: 1,
            session_epoch: 1,
            broker_id: 2,
            incarnation_id: 3,
            conn_id: 4,
            connected: true,
            expiry_secs: expiry,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will_id: Some(Uuid::new_v4()),
        };
        let now = 10_000;
        old.apply_owner_death(1_000, now);
        assert!(!old.connected);
        let resume = resumable(false, old.expiry_secs, old.expires_at_ms, now);
        let due = deadline(old.disconnected_at_ms, delay, old.expires_at_ms);
        assert_eq!(resume, present);
        assert_eq!(on_takeover(resume, due, now), expected);
    }
}

#[tokio::test]
async fn stale_closes_and_timers_cannot_touch_a_recreated_epoch_in_kv() {
    let store = mem_store().await;
    let client = Uuid::new_v4().to_string();
    let id = Uuid::new_v4();
    store.reserve_will(&client, id, 60).await.unwrap();
    let old = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: &client,
            broker_id: 1,
            incarnation_id: 10,
            conn_id: 1,
            clean_start: true,
            session_expiry_secs: 60,
            staged_will_id: Some(id),
        })
        .await
        .unwrap();
    let close = PendingClose {
        client_id: client.clone(),
        lease: old.lease.clone(),
        observed: Instant::now(),
        expiry_secs: 60,
        decision: CloseDecision::Trigger,
        cursors: vec![(StreamId(1), 100)],
    };
    assert!(matches!(
        store.disconnect_session(&close).await.unwrap(),
        DisconnectOutcome::Updated {
            ready_will_id: None,
            purge_enqueued: false,
            cleanup_will: false,
            waiting_due_at_ms: Some(_),
            session_expires_at_ms: Some(_),
        }
    ));
    let waiting = store.load_will_work(&client, id).await.unwrap().unwrap();
    assert_eq!(waiting.state, WorkState::Waiting);
    assert_eq!(
        store
            .list_cursors(&client, old.generation)
            .await
            .unwrap()
            .get(&StreamId(1))
            .copied(),
        Some(100)
    );
    assert!(!store.promote_waiting_will(&waiting).await.unwrap());

    let clean = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: &client,
            broker_id: 1,
            incarnation_id: 10,
            conn_id: 2,
            clean_start: true,
            session_expiry_secs: 0,
            staged_will_id: None,
        })
        .await
        .unwrap();
    assert_eq!(clean.ready_will_id, Some(id));
    let normal = PendingClose {
        lease: clean.lease,
        expiry_secs: 0,
        decision: CloseDecision::Cancel,
        ..close.clone()
    };
    store.disconnect_session(&normal).await.unwrap();
    assert!(store.load_session(&client).await.unwrap().is_none());

    let new = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: &client,
            broker_id: 1,
            incarnation_id: 10,
            conn_id: 3,
            clean_start: false,
            session_expiry_secs: 0,
            staged_will_id: None,
        })
        .await
        .unwrap();
    assert_eq!(new.session_epoch, close.lease.session_epoch);
    assert_ne!(new.generation, close.lease.generation);
    assert_ne!(new.root_revision, close.lease.root_revision);
    assert_eq!(
        store.disconnect_session(&close).await.unwrap(),
        DisconnectOutcome::Superseded
    );
    assert!(!store.promote_waiting_will(&waiting).await.unwrap());
    assert_eq!(
        store.load_session(&client).await.unwrap(),
        Some(new.lease.clone())
    );
    assert!(
        store
            .list_cursors(&client, new.generation)
            .await
            .unwrap()
            .is_empty()
    );
    let ready = store.load_will_work(&client, id).await.unwrap().unwrap();
    assert_eq!(ready.state, WorkState::Ready);
    assert_eq!(ready.closed_at_ms, waiting.closed_at_ms);
    assert!(ready.due_at_ms < waiting.due_at_ms);

    store
        .disconnect_session(&PendingClose {
            lease: new.lease,
            ..normal
        })
        .await
        .unwrap();
    assert!(store.finish_will(&ready).await.unwrap());
    let cleanup = store.load_will_work(&client, id).await.unwrap().unwrap();
    assert!(store.remove_will_work(&cleanup).await.unwrap());
}
