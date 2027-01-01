use super::keys::inflight_chunk_row_range;
use super::*;
use broker_core::record_batch::MqttRecordMetadata;
use common::types::StreamId;
use object_store::memory::InMemory;
use partition_client::{Condition, PartitionId, RangePartition};
use partition_server::PartitionStore;
use slatedb_wal::slatedb::{Db, config::Settings};
use std::time::Duration;

use crate::retained::RetainedIntent;
use crate::store::{
    DurableSub, InflightIn, InflightOut, InflightOutWrite, InflightRecordRef, InflightStep,
    Qos2BatchOutcome, Qos2DeleteOutcome, Qos2InBatch, Qos2InCommit, Qos2ReserveOutcome, Qos2Stage,
    Qos2UpdateOutcome, SubscribeBatch,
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
    SessionStore::new(PartitionClient::direct(ps), TABLE)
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
    let write_big = InflightOutWrite {
        packet_id: 11,
        inflight: &inflight,
        record_ref: None,
        known_chunks: None,
    };
    let (ok, chunks) = store
        .upsert_inflight_out(client_id, gen1, rev1, &write_big)
        .await
        .unwrap();
    assert!(ok);
    assert_eq!(chunks, 5);
    let listed = store.list_inflight_out(client_id, gen1).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].packet_id, 11);
    assert_eq!(listed[0].inflight.payload, big_payload);
    assert_eq!(listed[0].chunk_count, 5);
    assert!(listed[0].record_ref.is_none());

    // PubrelSent compacts I and deletes all 5 K chunks without a KV GET probe.
    let mut pubrel = inflight.clone();
    pubrel.step = InflightStep::PubrelSent;
    let write_pubrel = InflightOutWrite {
        packet_id: 11,
        inflight: &pubrel,
        record_ref: None,
        known_chunks: Some(listed[0].chunk_count),
    };
    let (ok, new_chunks) = store
        .upsert_inflight_out(client_id, gen1, rev1, &write_pubrel)
        .await
        .unwrap();
    assert!(ok);
    assert_eq!(new_chunks, 0);
    let (k_start, k_end) = inflight_chunk_row_range(gen1, 11);
    assert!(
        store
            .scan_row_range_all(client_id, k_start, k_end, PageLimit::default())
            .await
            .unwrap()
            .is_empty()
    );
    // Inline inflight delete using cached chunk count `Some(0)`.
    let inline_inf = InflightOut {
        step: InflightStep::PublishSent,
        qos: 1,
        retain: false,
        stream_id: Some(StreamId(7)),
        offset: 91,
        topic: "inline/topic".into(),
        metadata: MqttRecordMetadata::default(),
        sub_ids: vec![],
        payload: Bytes::from_static(b"hello"),
    };
    let write_inline = InflightOutWrite {
        packet_id: 12,
        inflight: &inline_inf,
        record_ref: None,
        known_chunks: None,
    };
    let (ok, inline_chunks) = store
        .upsert_inflight_out(client_id, gen1, rev1, &write_inline)
        .await
        .unwrap();
    assert!(ok);
    assert_eq!(inline_chunks, 0);
    assert!(
        store
            .delete_inflight_out(client_id, gen1, rev1, 12, Some(inline_chunks))
            .await
            .unwrap()
    );

    // 3. Inbound QoS 2 3-stage lifecycle, revision-cached fast path, & stale-lease rejection.
    let Qos2ReserveOutcome::Reserved(reserve_rev) = store
        .reserve_qos2_in(client_id, gen1, rev1, 1, 77)
        .await
        .unwrap()
    else {
        panic!("expected Reserved");
    };
    assert!(matches!(
        store
            .reserve_qos2_in(client_id, gen1, rev1, 1, 77)
            .await
            .unwrap(),
        Qos2ReserveOutcome::AlreadyExists(m, r) if m.stage == Qos2Stage::Reserved && r == reserve_rev
    ));
    let commit_rev = store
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
        .expect("commit_qos2_in should succeed");
    assert!(commit_rev > reserve_rev);
    let qos2_list = store.list_qos2_in(client_id, gen1).await.unwrap();
    assert_eq!(qos2_list.len(), 1);
    assert_eq!(qos2_list[0].0, 77);
    assert_eq!(qos2_list[0].2, commit_rev);
    assert_eq!(
        store
            .delete_qos2_in(client_id, gen1, rev1, 77, Some(commit_rev))
            .await
            .unwrap(),
        Qos2DeleteOutcome::Deleted
    );
    assert_eq!(
        store
            .delete_qos2_in(client_id, gen1, rev1, 77, Some(commit_rev))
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
            .delete_qos2_in(client_id, gen1, rev1, 77, None)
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

#[test]
fn session_partition_hash_prefix_roundtrips_and_shards_common_prefixes() {
    let mut quarters = [0usize; 4];
    for w in 0..64 {
        let cid = format!("b3-q2-w{w:03}");
        let pk = session_partition(&cid);
        assert_eq!(
            parse_session_partition_client_id(&pk.key),
            Some(cid.as_str())
        );
        let first = pk.key[0];
        let q = match first {
            b'0'..=b'3' => 0,
            b'4'..=b'7' => 1,
            b'8'..=b'b' => 2,
            b'c'..=b'f' => 3,
            other => panic!("unexpected hex prefix byte {other:#x}"),
        };
        quarters[q] += 1;
    }
    assert!(
        quarters.iter().all(|&c| c > 0),
        "common-prefix client IDs must hit all 4 NS_SESSION quarters: {quarters:?}"
    );
    // Reject truncated or mismatched prefix.
    assert_eq!(parse_session_partition_client_id(b""), None);
    assert_eq!(parse_session_partition_client_id(b"00"), None);
    let pk = session_partition("device-1");
    let mut tampered = pk.key.to_vec();
    tampered[0] = if tampered[0] == b'0' { b'1' } else { b'0' };
    assert_eq!(parse_session_partition_client_id(&tampered), None);
}

#[tokio::test]
async fn qos2_revision_cached_updates_and_stale_rev_fallback_preserve_invariants() {
    let store = mem_store().await;
    let client_id = "qos2-rev-cache-cli";
    let gen1 = Uuid::new_v4();
    let root = SessionRoot {
        generation: gen1,
        session_epoch: 1,
        broker_id: 1,
        incarnation_id: 1,
        conn_id: 1,
        connected: true,
        expiry_secs: 3600,
        disconnected_at_ms: 0,
        expires_at_ms: None,
        active_will: None,
    };
    let lease_rev = store
        .write_once(
            Uuid::new_v4(),
            &[
                Mutation::put(root_key(TABLE, client_id), root.encode().unwrap())
                    .when(Condition::Absent),
            ],
        )
        .await
        .unwrap();

    let Qos2ReserveOutcome::Reserved(rev_res) = store
        .reserve_qos2_in(client_id, gen1, lease_rev, 1, 55)
        .await
        .unwrap()
    else {
        panic!("expected Reserved");
    };
    let intent1 = RetainedIntent {
        op_id: Uuid::new_v4(),
        timestamp_ms: 1000,
        observed_rev: 0,
    };
    let commit = Qos2InCommit {
        session_epoch: 1,
        packet_id: 55,
        stream_id: StreamId(3),
        offset: 12,
        stage: Qos2Stage::Published,
        retain_intent: Some(intent1),
    };
    let rev_pub = store
        .commit_qos2_in(client_id, gen1, lease_rev, commit)
        .await
        .unwrap()
        .expect("commit Published");
    let mut marker = InflightIn {
        stream_id: StreamId(3),
        offset: 12,
        session_epoch: 1,
        stage: Qos2Stage::Published,
        retain_intent: Some(intent1),
    };

    // Fast-path update_qos2_retain_intent with exact cached revision.
    let intent2 = RetainedIntent {
        op_id: Uuid::new_v4(),
        timestamp_ms: 1000,
        observed_rev: 9,
    };
    let Qos2UpdateOutcome::Updated(rev_upd) = store
        .update_qos2_retain_intent(
            client_id,
            gen1,
            lease_rev,
            55,
            intent2,
            Some((marker, rev_pub)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Updated");
    };
    assert!(rev_upd > rev_pub);
    marker.retain_intent = Some(intent2);

    // Stale cached revision on complete_qos2_in falls back cleanly to GET+CAS and preserves (stream, offset).
    let Qos2UpdateOutcome::Updated(rev_done) = store
        .complete_qos2_in(client_id, gen1, lease_rev, 55, Some((marker, rev_res)))
        .await
        .unwrap()
    else {
        panic!("expected fallback Updated");
    };
    assert!(rev_done > rev_upd);
    let (stored, stored_rev) = store
        .get_qos2_in(client_id, gen1, 55)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_rev, rev_done);
    assert_eq!(stored.stage, Qos2Stage::Completed);
    assert_eq!(stored.stream_id, StreamId(3));
    assert_eq!(stored.offset, 12);
    assert!(stored.retain_intent.is_none());

    // Stale cached revision on delete_qos2_in also falls back cleanly instead of returning false NotFound.
    assert_eq!(
        store
            .delete_qos2_in(client_id, gen1, lease_rev, 55, Some(rev_res))
            .await
            .unwrap(),
        Qos2DeleteOutcome::Deleted
    );
    assert!(
        store
            .get_qos2_in(client_id, gen1, 55)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn record_ref_inflight_and_batched_qos2_and_outbound_mutations_roundtrip() {
    let store = mem_store().await;
    let client_id = "p2-batch-cli";
    let gen1 = Uuid::new_v4();
    let root = SessionRoot {
        generation: gen1,
        session_epoch: 1,
        broker_id: 1,
        incarnation_id: 1,
        conn_id: 1,
        connected: true,
        expiry_secs: 3600,
        disconnected_at_ms: 0,
        expires_at_ms: None,
        active_will: None,
    };
    let lease_rev = store
        .write_once(
            Uuid::new_v4(),
            &[
                Mutation::put(root_key(TABLE, client_id), root.encode().unwrap())
                    .when(Condition::Absent),
            ],
        )
        .await
        .unwrap();

    // 1. Batched inbound QoS 2 reserve -> commit -> combined delete+reserve in single write_batch.
    let Qos2BatchOutcome::Committed(rev_res) = store
        .apply_qos2_in_batch(
            client_id,
            gen1,
            lease_rev,
            &Qos2InBatch {
                session_epoch: 1,
                deletes: &[],
                reserves: &[1, 2, 3],
                commits: &[],
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Committed for batch reserve");
    };
    // Duplicate reserve returns ConditionConflict without mutating anything.
    assert_eq!(
        store
            .apply_qos2_in_batch(
                client_id,
                gen1,
                lease_rev,
                &Qos2InBatch {
                    session_epoch: 1,
                    deletes: &[],
                    reserves: &[2, 4],
                    commits: &[],
                },
            )
            .await
            .unwrap(),
        Qos2BatchOutcome::ConditionConflict
    );
    assert!(
        store
            .get_qos2_in(client_id, gen1, 4)
            .await
            .unwrap()
            .is_none()
    );

    // Commit pid 1 & 2, roll back pid 3 in one batch.
    let commits = [
        Qos2InCommit {
            session_epoch: 1,
            packet_id: 1,
            stream_id: StreamId(10),
            offset: 100,
            stage: Qos2Stage::Completed,
            retain_intent: None,
        },
        Qos2InCommit {
            session_epoch: 1,
            packet_id: 2,
            stream_id: StreamId(10),
            offset: 101,
            stage: Qos2Stage::Completed,
            retain_intent: None,
        },
    ];
    let Qos2BatchOutcome::Committed(rev_commit) = store
        .apply_qos2_in_batch(
            client_id,
            gen1,
            lease_rev,
            &Qos2InBatch {
                session_epoch: 1,
                deletes: &[(3, rev_res)],
                reserves: &[],
                commits: &commits,
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Committed for batch commit+rollback");
    };
    assert!(
        store
            .get_qos2_in(client_id, gen1, 3)
            .await
            .unwrap()
            .is_none()
    );

    // Combined PUBREL delete(1, 2) + fresh PUBLISH reserve(4, 5) in one batch.
    let Qos2BatchOutcome::Committed(_) = store
        .apply_qos2_in_batch(
            client_id,
            gen1,
            lease_rev,
            &Qos2InBatch {
                session_epoch: 1,
                deletes: &[(1, rev_commit), (2, rev_commit)],
                reserves: &[4, 5],
                commits: &[],
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Committed for combined delete+reserve");
    };
    let active_q2: Vec<u16> = store
        .list_qos2_in(client_id, gen1)
        .await
        .unwrap()
        .into_iter()
        .map(|(pid, _, _)| pid)
        .collect();
    assert_eq!(active_q2, vec![4, 5]);

    // 2. Batched outbound inflight with QoS 1 RecordRef + inline + reject QoS 2 RecordRef.
    let big_ref = InflightRecordRef {
        stream_id: StreamId(77),
        offset: 500,
        payload_len: 768 * 1024,
    };
    let qos2_bad_ref = InflightOut {
        step: InflightStep::PublishSent,
        qos: 2,
        retain: false,
        stream_id: Some(StreamId(77)),
        offset: 500,
        topic: "qos2/must/not/recordref".into(),
        metadata: MqttRecordMetadata {
            qos: 2,
            ..Default::default()
        },
        sub_ids: vec![],
        payload: Bytes::new(),
    };
    let bad_write = InflightOutWrite {
        packet_id: 20,
        inflight: &qos2_bad_ref,
        record_ref: Some(big_ref),
        known_chunks: None,
    };
    assert!(
        store
            .upsert_inflight_out(client_id, gen1, lease_rev, &bad_write)
            .await
            .is_err(),
        "QoS 2 InflightOut must reject RecordRef storage"
    );

    let inf_ref = InflightOut {
        step: InflightStep::PublishSent,
        qos: 1,
        retain: false,
        stream_id: None, // Simulates shared sub where cursor tracking is separate from record_ref.
        offset: 500,
        topic: "big/stream/ref".into(),
        metadata: MqttRecordMetadata {
            qos: 1,
            ..Default::default()
        },
        sub_ids: vec![7],
        payload: Bytes::new(),
    };
    let inf_inline = InflightOut {
        step: InflightStep::PublishSent,
        qos: 1,
        retain: true,
        stream_id: Some(StreamId(77)),
        offset: 501,
        topic: "small/inline".into(),
        metadata: MqttRecordMetadata {
            qos: 1,
            retain: true,
            ..Default::default()
        },
        sub_ids: vec![],
        payload: Bytes::from_static(b"tiny"),
    };
    let writes = [
        InflightOutWrite {
            packet_id: 21,
            inflight: &inf_ref,
            record_ref: Some(big_ref),
            known_chunks: None,
        },
        InflightOutWrite {
            packet_id: 22,
            inflight: &inf_inline,
            record_ref: None,
            known_chunks: None,
        },
    ];
    let (counts, _) = store
        .upsert_inflight_out_batch(client_id, gen1, lease_rev, &writes)
        .await
        .unwrap()
        .expect("batch upsert should succeed");
    assert_eq!(counts, vec![0, 0]);

    let listed = store.list_inflight_out(client_id, gen1).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].packet_id, 21);
    assert_eq!(listed[0].record_ref, Some(big_ref));
    assert!(listed[0].inflight.payload.is_empty());
    assert_eq!(listed[0].inflight.topic, "big/stream/ref");
    assert_eq!(listed[0].inflight.sub_ids, vec![7]);
    assert_eq!(listed[1].packet_id, 22);
    assert!(listed[1].record_ref.is_none());
    assert_eq!(listed[1].inflight.payload.as_ref(), b"tiny");

    assert!(
        store
            .delete_inflight_out_batch(client_id, gen1, lease_rev, &[(21, 0), (22, 0)])
            .await
            .unwrap()
    );
    assert!(
        store
            .list_inflight_out(client_id, gen1)
            .await
            .unwrap()
            .is_empty()
    );
}
