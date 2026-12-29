use super::keys::inflight_chunk_row_range;
use super::*;
use broker_core::record_batch::MqttRecordMetadata;
use broker_kv::{Condition, PartitionId, RangePartition};
use common::types::StreamId;
use object_store::memory::InMemory;
use partition_server::PartitionStore;
use slatedb_wal::slatedb::{Db, config::Settings};
use std::time::Duration;

use crate::retained::RetainedIntent;
use crate::store::{
    DurableSub, InflightIn, InflightOut, InflightStep, Qos2DeleteOutcome, Qos2InCommit,
    Qos2ReserveOutcome, Qos2Stage, SubscribeBatch,
};

const TABLE: TableId = TableId(1);

async fn mem_store() -> Arc<SessionStore> {
    let db = Db::builder("session-store-tests", Arc::new(InMemory::new()))
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let range = RangePartition {
        id: PartitionId(1),
        table: TABLE,
        lower: None,
        upper: None,
    };
    let ps = Arc::new(PartitionStore::from_db(db, range).await.unwrap());
    SessionStore::new(PartitionClient::local(ps), TABLE)
}

#[test]
fn all_nine_codecs_roundtrip_and_reject_corruption() {
    let gen_id = Uuid::new_v4();
    let will_id = Uuid::new_v4();

    // 1. SessionRoot (connected + disconnected + invalid invariants)
    let root_conn = SessionRoot {
        generation: gen_id,
        session_epoch: 7,
        broker_id: 2,
        incarnation_id: 99,
        conn_id: 123,
        connected: true,
        expiry_secs: 60,
        disconnected_at_ms: 0,
        expires_at_ms: None,
        active_will: Some(AttachedWill {
            will_id,
            delay_secs: 10,
            closed_at_ms: None,
            due_at_ms: None,
        }),
    };
    let raw = root_conn.encode().unwrap();
    assert_eq!(SessionRoot::decode(raw.clone()).unwrap(), root_conn);
    // Trailing byte rejected.
    let mut bad = raw.to_vec();
    bad.push(0);
    assert!(SessionRoot::decode(Bytes::from(bad)).is_err());
    // Truncated rejected.
    assert!(SessionRoot::decode(raw.slice(..10)).is_err());

    let mut bad_root = root_conn.clone();
    bad_root.expires_at_ms = Some(1000);
    assert!(bad_root.encode().is_err());

    let root_disc = SessionRoot {
        connected: false,
        disconnected_at_ms: 5000,
        expires_at_ms: Some(65_000),
        active_will: Some(AttachedWill {
            will_id,
            delay_secs: 10,
            closed_at_ms: Some(5000),
            due_at_ms: Some(15_000),
        }),
        ..root_conn
    };
    assert_eq!(
        SessionRoot::decode(root_disc.encode().unwrap()).unwrap(),
        root_disc
    );

    // 2. WillDecision (all 5 variants + mismatched UUID)
    let decisions = [
        WillDecision::Armed {
            generation: gen_id,
            session_epoch: 1,
            delay_secs: 5,
        },
        WillDecision::Waiting {
            generation: gen_id,
            session_epoch: 2,
            delay_secs: 5,
            closed_at_ms: 100,
            due_at_ms: 5100,
        },
        WillDecision::Ready {
            generation: gen_id,
            session_epoch: 2,
            closed_at_ms: 100,
            due_at_ms: 5100,
        },
        WillDecision::Cancelled {
            generation: gen_id,
            session_epoch: 3,
        },
        WillDecision::Aborted {
            aborted_at_ms: 9999,
        },
    ];
    for d in decisions {
        let b = d.encode(will_id).unwrap();
        assert_eq!(WillDecision::decode(b.clone(), will_id).unwrap(), d);
        assert!(WillDecision::decode(b, Uuid::new_v4()).is_err());
    }

    // 3. PurgeMarker
    let pm = PurgeMarker {
        generation: gen_id,
        created_at_ms: 42_000,
    };
    let pmb = pm.encode().unwrap();
    assert_eq!(PurgeMarker::decode(pmb.clone(), gen_id).unwrap(), pm);
    assert!(PurgeMarker::decode(pmb, Uuid::new_v4()).is_err());

    // 4. SubscriptionRecord
    let sub = DurableSub {
        max_qos: 2,
        no_local: true,
        retain_as_published: true,
        retain_handling: 1,
        sub_id: Some(77),
        subscribed_at_ms: 12345,
    };
    assert_eq!(
        decode_subscription(encode_subscription(&sub).unwrap()).unwrap(),
        sub
    );

    // 5 & 6. CursorRecord / FilterFloorRecord
    let cr = CursorRecord {
        ack_offset: 98765,
        updated_at_ms: 54321,
    };
    assert_eq!(CursorRecord::decode(cr.encode()).unwrap(), cr);

    // 7. InflightOutManifest (Inline + Chunked + compact PubrelSent)
    let mut metadata = MqttRecordMetadata {
        qos: 2,
        retain: true,
        publisher_client_id: Some("pub-1".into()),
        content_type: Some("application/json".into()),
        ..Default::default()
    };
    metadata.user_properties.push(("k".into(), "v".into()));
    let m_inline = InflightOutManifest {
        step: InflightStep::PublishSent,
        qos: 2,
        retain: true,
        stream_id: Some(StreamId(7)),
        offset: 42,
        topic: "a/b/c".into(),
        metadata: metadata.clone(),
        sub_ids: vec![1, 2],
        storage: InflightPayloadStorage::Inline(Bytes::from_static(b"hello")),
    };
    assert_eq!(
        InflightOutManifest::decode(m_inline.encode().unwrap()).unwrap(),
        m_inline
    );

    let m_pubrel = InflightOutManifest {
        step: InflightStep::PubrelSent,
        qos: 2,
        retain: false,
        stream_id: Some(StreamId(7)),
        offset: 42,
        topic: String::new(),
        metadata: MqttRecordMetadata::default(),
        sub_ids: vec![],
        storage: InflightPayloadStorage::Inline(Bytes::new()),
    };
    let pubrel_bytes = m_pubrel.encode().unwrap();
    assert!(pubrel_bytes.len() <= 17);
    assert_eq!(InflightOutManifest::decode(pubrel_bytes).unwrap(), m_pubrel);

    // 8. InflightChunkRecord
    let chunk = InflightChunkRecord {
        inflight_nonce: Uuid::new_v4(),
        chunk_bytes: Bytes::from(vec![0xAB; 1024]),
    };
    assert_eq!(
        InflightChunkRecord::decode(chunk.encode().unwrap()).unwrap(),
        chunk
    );

    // 9. Qos2InRecord
    let q2 = InflightIn {
        stream_id: StreamId(3),
        offset: 99,
        session_epoch: 5,
        stage: Qos2Stage::Published,
        retain_intent: Some(RetainedIntent {
            op_id: Uuid::new_v4(),
            timestamp_ms: 888,
            observed_rev: 12,
        }),
    };
    assert_eq!(decode_qos2_in(encode_qos2_in(&q2).unwrap()).unwrap(), q2);
}

#[tokio::test]
async fn wal_frame_preflight_matches_partition_server_exact_boundary() {
    let store = mem_store().await;
    let client_id = "cid-exact-boundary";
    let gen_id = Uuid::new_v4();
    let root = SessionRoot {
        generation: gen_id,
        session_epoch: 1,
        broker_id: 1,
        incarnation_id: 1,
        conn_id: 1,
        connected: true,
        expiry_secs: 60,
        disconnected_at_ms: 0,
        expires_at_ms: None,
        active_will: None,
    };
    let lease_rev = store
        .write_once(
            Uuid::new_v4(),
            &[Mutation::put(
                root_key(TABLE, client_id),
                root.encode().unwrap(),
            )],
        )
        .await
        .unwrap();

    let ikey = inflight_out_key(TABLE, client_id, gen_id, 1);
    let probe = [
        Mutation::check(root_key(TABLE, client_id), Condition::Revision(lease_rev)),
        Mutation::put(ikey.clone(), Bytes::new()),
    ];
    let overhead = estimate_batch_wal_bytes(&probe).unwrap();
    let exact_val = Bytes::from(vec![b'x'; MAX_WAL_FRAME_BYTES - overhead]);
    let ok_ops = [
        Mutation::check(root_key(TABLE, client_id), Condition::Revision(lease_rev)),
        Mutation::put(ikey.clone(), exact_val),
    ];
    assert_eq!(
        estimate_batch_wal_bytes(&ok_ops).unwrap(),
        MAX_WAL_FRAME_BYTES
    );
    store.write_once(Uuid::new_v4(), &ok_ops).await.unwrap();

    // +1 byte fails preflight before reaching SlateDB!
    let over_ops = [
        Mutation::check(root_key(TABLE, client_id), Condition::Revision(lease_rev)),
        Mutation::put(
            ikey,
            Bytes::from(vec![b'x'; MAX_WAL_FRAME_BYTES - overhead + 1]),
        ),
    ];
    assert!(matches!(
        preflight_batch(&over_ops),
        Err(BrokerError::MessageTooLarge {
            actual_bytes,
            max_bytes,
            ..
        })
            if actual_bytes == MAX_WAL_FRAME_BYTES + 1 && max_bytes == MAX_WAL_FRAME_BYTES
    ));
}

#[tokio::test]
async fn chunked_inflight_monotonic_cursors_qos2_and_generation_purge_e2e() {
    let store = mem_store().await;
    let client_id = "cid-e2e";
    let gen1 = Uuid::new_v4();
    let root1 = SessionRoot {
        generation: gen1,
        session_epoch: 1,
        broker_id: 1,
        incarnation_id: 10,
        conn_id: 1,
        connected: true,
        expiry_secs: 60,
        disconnected_at_ms: 0,
        expires_at_ms: None,
        active_will: None,
    };
    let rev1 = store
        .write_once(
            Uuid::new_v4(),
            &[Mutation::put(
                root_key(TABLE, client_id),
                root1.encode().unwrap(),
            )],
        )
        .await
        .unwrap();

    // 1. Subscriptions + monotonic cursors + filter floors.
    let sub = DurableSub {
        max_qos: 2,
        no_local: false,
        retain_as_published: true,
        retain_handling: 0,
        sub_id: Some(9),
        subscribed_at_ms: 100,
    };
    assert!(
        store
            .persist_subscribe_batch(
                client_id,
                gen1,
                rev1,
                &SubscribeBatch {
                    subs: &[("sensors/#".into(), sub)],
                    cursors: &[(StreamId(7), 50)],
                    filter_floors: &[("sensors/#".into(), StreamId(7), 50)],
                    now_ms: 100,
                },
            )
            .await
            .unwrap()
    );
    // Reordered lower cursor update must NOT rewind!
    assert!(
        store
            .upsert_cursors_monotonic(client_id, gen1, rev1, &[(StreamId(7), 20)], 110)
            .await
            .unwrap()
    );
    assert_eq!(
        store.list_cursors(client_id, gen1).await.unwrap()[&StreamId(7)],
        50
    );
    assert!(
        store
            .upsert_cursors_monotonic(client_id, gen1, rev1, &[(StreamId(7), 88)], 120)
            .await
            .unwrap()
    );
    assert_eq!(
        store.list_cursors(client_id, gen1).await.unwrap()[&StreamId(7)],
        88
    );
    assert_eq!(
        store
            .get_filter_floor(client_id, gen1, "sensors/#", StreamId(7))
            .await
            .unwrap(),
        Some(50)
    );

    // 2. Large 2.5 MiB outbound InflightOut -> chunked K rows -> exact reassembly -> PubrelSent strips chunks!
    let big_payload = Bytes::from(vec![0x5Au8; 2 * 1024 * 1024 + 500_000]);
    let inflight = InflightOut {
        step: InflightStep::PublishSent,
        qos: 2,
        retain: false,
        stream_id: Some(StreamId(7)),
        offset: 88,
        topic: "sensors/big".into(),
        metadata: MqttRecordMetadata {
            qos: 2,
            ..Default::default()
        },
        sub_ids: vec![9],
        payload: big_payload.clone(),
    };
    let (ok, chunks) = store
        .upsert_inflight_out(client_id, gen1, rev1, 11, &inflight)
        .await
        .unwrap();
    assert!(ok);
    assert_eq!(chunks, 5);
    let listed = store.list_inflight_out(client_id, gen1).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].0, 11);
    assert_eq!(listed[0].1.payload, big_payload);

    // PubrelSent compacts I and deletes all 5 K chunks.
    let mut pubrel = inflight.clone();
    pubrel.step = InflightStep::PubrelSent;
    let (ok, _) = store
        .upsert_inflight_out(client_id, gen1, rev1, 11, &pubrel)
        .await
        .unwrap();
    assert!(ok);
    let (k_start, k_end) = inflight_chunk_row_range(gen1, 11);
    assert!(
        store
            .scan_row_range_all(client_id, k_start, k_end, PageLimit::default())
            .await
            .unwrap()
            .is_empty()
    );

    // 3. Inbound QoS 2 3-stage lifecycle & stale-lease rejection.
    assert_eq!(
        store
            .reserve_qos2_in(client_id, gen1, rev1, 1, 77)
            .await
            .unwrap(),
        Qos2ReserveOutcome::Reserved
    );
    assert!(matches!(
        store
            .reserve_qos2_in(client_id, gen1, rev1, 1, 77)
            .await
            .unwrap(),
        Qos2ReserveOutcome::AlreadyExists(m) if m.stage == Qos2Stage::Reserved
    ));
    assert!(
        store
            .commit_qos2_in(
                client_id,
                gen1,
                rev1,
                Qos2InCommit {
                    session_epoch: 1,
                    packet_id: 77,
                    stream_id: StreamId(7),
                    offset: 90,
                    stage: Qos2Stage::Completed,
                    retain_intent: None,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .delete_qos2_in(client_id, gen1, rev1, 77)
            .await
            .unwrap(),
        Qos2DeleteOutcome::Deleted
    );
    assert_eq!(
        store
            .delete_qos2_in(client_id, gen1, rev1, 77)
            .await
            .unwrap(),
        Qos2DeleteOutcome::NotFound
    );

    // 4. Clean Start cutover to gen2 + PurgeMarker(gen1) -> stale rev1 rejected, purge drains to 0!
    let gen2 = Uuid::new_v4();
    let root2 = SessionRoot {
        generation: gen2,
        session_epoch: 2,
        ..root1
    };
    let marker = PurgeMarker {
        generation: gen1,
        created_at_ms: 200,
    };
    let rev2 = store
        .write_once(
            Uuid::new_v4(),
            &[
                Mutation::put(root_key(TABLE, client_id), root2.encode().unwrap())
                    .when(Condition::Revision(rev1)),
                Mutation::put(
                    purge_marker_key(TABLE, client_id, gen1),
                    marker.encode().unwrap(),
                )
                .when(Condition::Absent),
            ],
        )
        .await
        .unwrap();
    assert!(rev2 > rev1);
    // Stale rev1 rejected immediately by Check(b"s", Revision(rev1))!
    assert_eq!(
        store
            .reserve_qos2_in(client_id, gen1, rev1, 1, 88)
            .await
            .unwrap(),
        Qos2ReserveOutcome::EpochMismatch
    );
    assert_eq!(
        store
            .delete_qos2_in(client_id, gen1, rev1, 77)
            .await
            .unwrap(),
        Qos2DeleteOutcome::EpochMismatch
    );
    // New generation sees 0 old rows immediately (O(1) Clean Start).
    assert!(
        store
            .list_subscriptions(client_id, gen2)
            .await
            .unwrap()
            .is_empty()
    );

    // Bounded purge drains every gen1 row and deletes PurgeMarker.
    let purged = store.purge_generation(client_id, gen1).await.unwrap();
    assert_eq!(purged, 4); // 1 sub + 1 cursor + 1 filter_floor + 1 inflight
    assert!(
        store
            .get_purge_marker(client_id, gen1)
            .await
            .unwrap()
            .is_none()
    );
    let (g1_start, g1_end) = gen_row_range(gen1);
    assert!(
        store
            .scan_row_range_all(client_id, g1_start, g1_end, PageLimit::default())
            .await
            .unwrap()
            .is_empty()
    );
}
