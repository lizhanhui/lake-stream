use std::time::Duration;

use broker_core::record_batch::MqttRecordMetadata;
use object_store::memory::InMemory;
use partition_client::{Partition, PartitionId};
use partition_server::PartitionStore;
use slatedb_wal::slatedb::{Db, config::Settings};

use super::super::record::{WillClaim, WillStep, decode_body, encode_body};
use super::*;
use crate::client_hash::parse_client_bucket_key;
use crate::retained::{NS_SYSTEM, RetainedIntent};
use crate::session_store::NS_SESSION;
use crate::store::{MAX_TOPIC_BYTES, NewWill};

const TABLE: TableId = TableId(19);
const CLIENT: &str = "Client-一";

fn range(lower: Option<PartitionKey>, upper: Option<PartitionKey>) -> RangePartition {
    RangePartition {
        id: PartitionId(1),
        table: TABLE,
        lower,
        upper,
    }
}

fn will() -> NewWill {
    NewWill {
        delay_secs: u32::MAX,
        message_expiry_secs: Some(0),
        topic: "$status/一".to_owned(),
        payload: Bytes::from_static(b"\xff\0\xff"),
        metadata: MqttRecordMetadata {
            publisher_client_id: Some(CLIENT.into()),
            retain: true,
            qos: 2,
            user_properties: vec![("a".into(), "1".into()), ("a".into(), "2".into())],
            response_topic: Some("r/t".into()),
            content_type: Some("application/test".into()),
            correlation_data: Some(Bytes::from_static(b"\xff\0")),
            ..Default::default()
        },
    }
}

async fn open() -> Arc<PartitionStore> {
    let db = Db::builder("will", Arc::new(InMemory::new()))
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    Arc::new(
        PartitionStore::from_db(db, range(None, None))
            .await
            .unwrap(),
    )
}

#[test]
fn local_range_must_cover_retained_recovery_even_when_retain_is_disabled() {
    let start = |ns| Some(PartitionKey::new(ns, Bytes::new()));
    let end = start(NS_INDEX + 1);
    let wills_only = range(start(NS_WILL), end.clone());
    let missing_normal = range(start(NS_SYSTEM), end.clone());
    let missing_session = range(start(NS_NORMAL), start(NS_SESSION));
    let missing_index = range(start(NS_NORMAL), start(NS_INDEX));
    let all = range(start(NS_NORMAL), end);
    assert!(!covers_mqtt_objects(TABLE, [&wills_only]));
    assert!(!covers_mqtt_objects(TABLE, [&missing_normal]));
    assert!(!covers_mqtt_objects(TABLE, [&missing_session]));
    assert!(!covers_mqtt_objects(TABLE, [&missing_index]));
    assert!(covers_mqtt_objects(TABLE, [&all]));
}

#[test]
fn split_routes_must_cover_all_topics_and_clients() {
    let cut = PartitionKey::new(NS_WILL, "m");
    let left = range(None, Some(cut.clone()));
    let right = range(Some(cut), None);
    assert!(covers_mqtt_objects(TABLE, [&left, &right]));
    assert!(!covers_mqtt_objects(TableId(1), [&left, &right]));
    assert!(!covers_mqtt_objects(TABLE, [&left]));
    assert!(!covers_mqtt_objects(TABLE, [&right]));
    assert!(!covers_mqtt_objects(
        TABLE,
        [&left, &range(Some(PartitionKey::new(NS_WILL, "n")), None)]
    ));
    let system = PartitionKey::new(NS_SYSTEM, Bytes::new());
    let will = PartitionKey::new(NS_WILL, Bytes::new());
    let normal = range(None, Some(system.clone()));
    let system_topics = range(Some(system), Some(will.clone()));
    let wills = range(Some(will), None);
    assert!(covers_mqtt_objects(
        TABLE,
        [&normal, &system_topics, &wills]
    ));
    assert!(!covers_mqtt_objects(TABLE, [&normal, &wills]));
    assert!(!covers_mqtt_objects(TABLE, [&system_topics, &wills]));
}

#[test]
fn codecs_reject_truncation_mismatched_keys_and_invalid_state() {
    let id = Uuid::new_v4();
    let [b, p] = keys(TABLE, CLIENT, id);
    assert!(b.same_group(&p));
    assert_eq!(parse_client_bucket_key(&b.partition.key), Some(CLIENT));
    assert_eq!(parse_row_key(&b.row), Some(id));
    assert_eq!(parse_row_key(&p.row), Some(id));
    assert_eq!(parse_row_key(&p.row[1..]), None);
    let mut w = will();
    for size in [0, u16::MAX as usize] {
        w.payload = Bytes::from(vec![0xff; size]);
        let raw = encode_body(id, &w, &w.metadata.encode());
        let body = decode_body(raw.clone(), id, CLIENT).unwrap();
        assert_eq!(body.payload, w.payload);
        assert_eq!(body.metadata, w.metadata);
        assert_eq!(body.message_expiry_secs, Some(0));
        assert!(decode_body(raw.clone(), id, "client-一").is_none());
        assert!(decode_body(raw.clone(), Uuid::new_v4(), CLIENT).is_none());
        assert!(decode_body(raw.slice(..raw.len() - 1), id, CLIENT).is_none());
        let mut bad = raw.to_vec();
        bad[0] = 2;
        assert!(decode_body(bad.into(), id, CLIENT).is_none());
    }
    let prepared = WillProgress {
        step: WillStep::Prepared,
        claim: Some(WillClaim {
            token: Uuid::new_v4(),
            until_ms: 900,
        }),
        publish_ms: Some(123),
        retained: Some(RetainedIntent {
            op_id: Uuid::new_v4(),
            timestamp_ms: 123,
            observed_rev: 9,
        }),
    };
    let raw = prepared.encode(id);
    assert_eq!(raw.len(), MAX_PROGRESS_BYTES);
    assert_eq!(WillProgress::decode(raw.clone(), id, true), Some(prepared));
    for end in 0..raw.len() {
        assert!(WillProgress::decode(raw.slice(..end), id, true).is_none());
    }
    assert!(WillProgress::decode(raw, id, false).is_none());
    assert!(!prepared.can_advance_to(WillProgress {
        publish_ms: Some(124),
        ..prepared
    }));
    assert!(!prepared.can_advance_to(WillProgress {
        step: WillStep::Done,
        claim: None,
        ..prepared
    }));
}

#[test]
fn admission_rejects_truncating_metadata_and_wrong_publisher() {
    let store = WillStore {
        kv: None,
        table: TABLE,
    };
    let id = Uuid::new_v4();
    let mut w = will();
    assert!(store.validate("other", id, &w).is_err());
    w.metadata.user_properties = vec![Default::default(); 65536];
    assert!(matches!(
        store.validate(CLIENT, id, &w),
        Err(BrokerError::MessageTooLarge { .. })
    ));
    w.metadata.user_properties = vec![(String::new(), "a".repeat(65536))];
    assert!(store.validate(CLIENT, id, &w).is_err());
    w.metadata.user_properties.clear();
    w.metadata.expiry_at_ms = Some(12);
    assert!(store.validate(CLIENT, id, &w).is_err());
}

#[tokio::test]
async fn two_row_budget_matches_partition_server_including_zero_escapes() {
    let db = open().await;
    let [b, p] = keys(TABLE, "a\0b", Uuid::new_v4());
    let size = MAX_WAL_FRAME_BYTES - two_put_bytes(&b, 0, &p, 21).unwrap();
    let batch = |size| {
        [
            Mutation::put(b.clone(), vec![0; size]).when(Condition::Absent),
            Mutation::put(p.clone(), vec![0; 21]).when(Condition::Absent),
        ]
    };
    assert!(matches!(
        db.write_batch(Uuid::new_v4(), &batch(size + 1)).await,
        Err(KvError::Invalid { .. })
    ));
    db.write_batch(Uuid::new_v4(), &batch(size)).await.unwrap();
    db.close().await.unwrap();
}

#[test]
fn admission_checks_larger_retained_group_including_absolute_expiry() {
    let store = WillStore {
        kv: None,
        table: TABLE,
    };
    let mut w = will();
    w.topic = "a".repeat(MAX_TOPIC_BYTES);
    w.message_expiry_secs = Some(1);
    w.metadata.user_properties = vec![(String::new(), "a".repeat(65_000)); 16];
    w.metadata.user_properties.push(Default::default());
    let key = topic_key(TABLE, &w.topic);
    let guard = Key {
        row: Bytes::from_static(b"v"),
        ..key.clone()
    };
    let overhead = two_put_bytes(
        &key,
        17 + 8 + w.metadata.encode().len() + w.payload.len(),
        &guard,
        1,
    )
    .unwrap();
    w.metadata.user_properties.last_mut().unwrap().1 = "a".repeat(MAX_WAL_FRAME_BYTES - overhead);
    let id = Uuid::new_v4();
    store.validate(CLIENT, id, &w).unwrap();
    w.metadata.user_properties.last_mut().unwrap().1.push('a');
    assert!(matches!(
        store.validate(CLIENT, id, &w),
        Err(BrokerError::MessageTooLarge { .. })
    ));
    w.metadata.retain = false;
    store.validate(CLIENT, id, &w).unwrap();
}

#[tokio::test]
async fn lost_stage_claim_and_cleanup_replies_replay_identical_requests() {
    use partition_client::{Cursor, Page, PageLimit, Query, Record, UnknownOutcomeSnafu};
    use std::sync::Mutex;

    struct LoseFirstReply {
        db: Arc<PartitionStore>,
        pending: Mutex<Option<Uuid>>,
    }

    #[async_trait::async_trait]
    impl Partition for LoseFirstReply {
        async fn get(&self, key: &Key) -> partition_client::Result<Option<Record>> {
            self.db.get(key).await
        }
        async fn multi_get(&self, keys: &[Key]) -> partition_client::Result<Vec<Option<Record>>> {
            self.db.multi_get(keys).await
        }
        async fn scan(
            &self,
            query: Query,
            limit: PageLimit,
            cursor: Option<Cursor>,
        ) -> partition_client::Result<Page> {
            self.db.scan(query, limit, cursor).await
        }
        async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> partition_client::Result<u64> {
            let rev = self.db.write_batch(id, ops).await?;
            let mut pending = self.pending.lock().unwrap();
            if let Some(original) = pending.take() {
                assert_eq!(original, id);
                return Ok(rev);
            }
            *pending = Some(id);
            UnknownOutcomeSnafu.fail()
        }
    }

    let db = open().await;
    let client = PartitionClient::direct(Arc::new(LoseFirstReply {
        db: db.clone(),
        pending: Mutex::default(),
    }));
    let store = WillStore::new(client, TABLE);
    let id = Uuid::new_v4();
    store.stage(CLIENT, id, &will()).await.unwrap();
    let pair = store.load(CLIENT, id).await.unwrap().unwrap();
    let next = WillProgress {
        claim: Some(WillClaim {
            token: Uuid::new_v4(),
            until_ms: 123,
        }),
        ..pair.progress
    };
    assert!(
        store
            .cas_progress(CLIENT, id, &pair, next)
            .await
            .unwrap()
            .is_some()
    );
    store.cleanup(CLIENT, id).await.unwrap();
    assert!(store.load(CLIENT, id).await.unwrap().is_none());
    assert_eq!(db.metrics_snapshot().idempotent_replays_total, 3);
    db.close().await.unwrap();
}

#[tokio::test]
async fn receipts_cas_and_cleanup_preserve_other_generations() {
    let db = open().await;
    let store = WillStore::new(PartitionClient::direct(db.clone()), TABLE);
    let (id, other) = (Uuid::new_v4(), Uuid::new_v4());
    let mut w = will();
    let batch = store.stage_batch(CLIENT, id, &w).unwrap();
    let op = Uuid::new_v4();
    let rev = db.write_batch(op, &batch).await.unwrap();
    assert_eq!(rev, db.write_batch(op, &batch).await.unwrap());
    assert!(matches!(
        db.write_batch(op, &batch[..1]).await,
        Err(KvError::RequestMismatch { .. })
    ));
    store.stage(CLIENT, id, &w).await.unwrap();
    w.payload = Bytes::new();
    assert!(store.stage(CLIENT, id, &w).await.is_err());
    store.stage(CLIENT, other, &w).await.unwrap();
    let pair = store.load(CLIENT, id).await.unwrap().unwrap();
    assert_eq!(pair.body_revision, rev);
    assert_eq!(pair.progress_revision, rev);
    let claim = WillProgress {
        claim: Some(WillClaim {
            token: Uuid::new_v4(),
            until_ms: 99,
        }),
        ..pair.progress
    };
    let revision = store
        .cas_progress(CLIENT, id, &pair, claim)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .cas_progress(CLIENT, id, &pair, claim)
            .await
            .unwrap()
            .is_none()
    );
    let claimed = store.load(CLIENT, id).await.unwrap().unwrap();
    assert_eq!(claimed.body_revision, rev);
    assert_eq!(claimed.progress_revision, revision);
    assert_eq!(claimed.progress, claim);
    store.cleanup(CLIENT, id).await.unwrap();
    store.cleanup(CLIENT, id).await.unwrap();
    assert!(store.load(CLIENT, id).await.unwrap().is_none());
    assert!(store.load(CLIENT, other).await.unwrap().is_some());
    let [b, p] = keys(TABLE, CLIENT, other);
    db.delete(Uuid::new_v4(), b).await.unwrap();
    assert!(store.cleanup(CLIENT, other).await.is_err());
    assert!(db.get(&p).await.unwrap().is_some());
    db.close().await.unwrap();
}
