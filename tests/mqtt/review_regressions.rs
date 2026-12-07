use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use broker_core::mesh::MeshMsg;
use bytes::Bytes;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{ApiKey, ProduceRequest, ProduceResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use kv_store::memory::MemoryKvStore;
use kv_store::{BackendSnafu, KvError, KvPair, KvStore, KvTransaction, KvWriteOp};
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, WillMessage, reason,
};
use protocol_mqtt::keys::MqttKeyspace;
use serial_test::serial;

use crate::helpers::{RawKafkaClient, RawMqttClient, UnifiedTestCluster, encode_kafka_batch};

/// Fault-injecting `KvStore` wrapper around [`MemoryKvStore`] for deterministic error-path tests.
struct FaultyKvStore {
    inner: MemoryKvStore,
    fail_put_substr: parking_lot::Mutex<Option<(Vec<u8>, usize)>>,
    fail_write_batch_substr: parking_lot::Mutex<Option<(Vec<u8>, usize)>>,
    put_failures_injected: AtomicUsize,
    batch_failures_injected: AtomicUsize,
}

impl FaultyKvStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryKvStore::new(),
            fail_put_substr: parking_lot::Mutex::new(None),
            fail_write_batch_substr: parking_lot::Mutex::new(None),
            put_failures_injected: AtomicUsize::new(0),
            batch_failures_injected: AtomicUsize::new(0),
        })
    }

    fn arm_fail_put(&self, key_substr: &[u8], count: usize) {
        *self.fail_put_substr.lock() = Some((key_substr.to_vec(), count));
    }

    fn arm_fail_write_batch(&self, key_substr: &[u8], count: usize) {
        *self.fail_write_batch_substr.lock() = Some((key_substr.to_vec(), count));
    }
}

#[async_trait::async_trait]
impl KvStore for FaultyKvStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        self.inner.get(key).await
    }

    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<KvPair>, KvError> {
        self.inner.batch_get(keys).await
    }

    async fn scan_prefix(&self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError> {
        self.inner.scan_prefix(prefix, limit).await
    }

    async fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: u32,
    ) -> Result<Vec<KvPair>, KvError> {
        self.inner.scan_range(start_key, end_key, limit).await
    }

    async fn put(&self, key: Vec<u8>, value: Bytes) -> Result<(), KvError> {
        let should_fail = {
            let mut guard = self.fail_put_substr.lock();
            if let Some((ref needle, ref mut remaining)) = *guard
                && *remaining > 0
                && key.windows(needle.len()).any(|w| w == needle.as_slice())
            {
                *remaining -= 1;
                true
            } else {
                false
            }
        };
        if should_fail {
            self.put_failures_injected.fetch_add(1, Ordering::Relaxed);
            return BackendSnafu {
                message: "injected kv.put failure",
            }
            .fail();
        }
        self.inner.put(key, value).await
    }

    async fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.inner.delete(key).await
    }

    async fn write_batch(&self, ops: Vec<KvWriteOp>) -> Result<(), KvError> {
        let should_fail = {
            let mut guard = self.fail_write_batch_substr.lock();
            if let Some((ref needle, ref mut remaining)) = *guard
                && *remaining > 0
                && ops.iter().any(|op| {
                    let k = match op {
                        KvWriteOp::Put { key, .. } | KvWriteOp::Delete { key } => key,
                    };
                    k.windows(needle.len()).any(|w| w == needle.as_slice())
                })
            {
                *remaining -= 1;
                true
            } else {
                false
            }
        };
        if should_fail {
            self.batch_failures_injected.fetch_add(1, Ordering::Relaxed);
            return BackendSnafu {
                message: "injected kv.write_batch failure",
            }
            .fail();
        }
        self.inner.write_batch(ops).await
    }

    async fn begin_txn(&self) -> Result<Box<dyn KvTransaction>, KvError> {
        self.inner.begin_txn().await
    }
}

fn connect_v5(client_id: &str, clean_start: bool, expiry: u32) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: expiry,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
    })
}

/// Covers MQTT-002 (stale incarnation rejection) and MQTT-003 (failed KV route checkpoint retry
/// + verified anti-entropy snapshot resync without writing stale KV back as truth).
#[tokio::test]
#[serial]
async fn stale_incarnation_and_kv_checkpoint_failure_resync() {
    let faulty_kv = FaultyKvStore::new();
    let cluster = UnifiedTestCluster::start_with_kv(2, vec![100, 10], faulty_kv.clone()).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let b2_local = b2.ctx.registry.local().clone();

    // Inject 1 KV write_batch failure on route checkpointing for Broker 2.
    faulty_kv.arm_fail_write_batch(b"route/broker/", 1);

    // Subscribe on Broker 2 (`resync/topic`).
    let mut sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5("resync-sub", true, 0)).await;
    let _ = sub.recv(Duration::from_secs(3)).await;
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "resync/topic".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    // 1. MQTT-002: Inject a late stale-incarnation delta & digest for Broker 2 onto Broker 1.
    // Even with a different incarnation ID, Broker 1 must ignore it and preserve live routes!
    let stale_inc = b2_local.incarnation_id.wrapping_add(12345).max(1);
    b1.ctx.mesh.dispatch_local(MeshMsg::SubRouteDelta {
        broker_id: b2_local.broker_id,
        incarnation_id: stale_inc,
        seq: 999,
        added: vec!["bogus/#".into()],
        removed: vec!["resync/topic".into()],
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        b1.ctx.sub_router.match_brokers("resync/topic").as_slice(),
        &[b2_local.broker_id]
    );
    assert!(b1.ctx.sub_router.match_brokers("bogus/x").is_empty());

    // 2. MQTT-003: Simulate that Broker 1 missed the delta AND Broker 2's KV checkpoint failed once.
    // Wipe Broker 1's view of Broker 2's live routes, then fire Broker 2's SubRouteDigest.
    // Because KV is missing the route (CRC mismatch), Broker 1 requests SubRouteSnapshot directly
    // from Broker 2 and converges to `resync/topic`!
    assert!(
        faulty_kv.batch_failures_injected.load(Ordering::Relaxed) >= 1,
        "expected injected route KV failure"
    );
    b1.ctx
        .sub_router
        .replace_broker_routes(b2_local.broker_id, b2_local.incarnation_id, &[]);
    assert!(b1.ctx.sub_router.match_brokers("resync/topic").is_empty());

    b2.mqtt.local_subs().broadcast_route_digest();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while b1.ctx.sub_router.match_brokers("resync/topic").is_empty()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        b1.ctx.sub_router.match_brokers("resync/topic").as_slice(),
        &[b2_local.broker_id],
        "peer must recover routes via SubRouteSnapshot even when KV lagged/failed"
    );

    // And the re-queued KV checkpoint succeeds on retry.
    b2.mqtt.local_subs().flush_kv_route_deltas().await;
    let route_prefix = b2
        .ctx
        .broker_route_kv_prefix(b2_local.broker_id, b2_local.incarnation_id);
    let stored = faulty_kv.scan_prefix(&route_prefix, 100).await.unwrap();
    assert!(
        stored.iter().any(|(k, _)| k.ends_with(b"resync/topic")),
        "re-queued route checkpoint must be persisted to KV after retry"
    );

    cluster.stop().await;
}

/// Covers MQTT-005 (credential rejection before lease) and MQTT-006 (v5 `no_local` + client
/// `receive_maximum = 1` outbound flow control).
#[tokio::test]
#[serial]
async fn auth_rejection_no_local_and_receive_maximum_flow_control() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_mqtt = cluster.broker(0).mqtt_addr();
    let b2_mqtt = cluster.broker(1).mqtt_addr();
    let ks = MqttKeyspace::new(&cluster.broker(0).ctx.config.cluster_id);

    // 1. MQTT-005: Credentials supplied on anonymous broker -> rejected with Not Authorized (0x05 / 0x87)
    // and NO session lease created in KvStore!
    for (ver, expected_rc) in [
        (ProtocolVersion::V311, 0x05u8),
        (ProtocolVersion::V5, reason::NOT_AUTHORIZED),
    ] {
        let mut c = RawMqttClient::connect_tcp(b1_mqtt, ver).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ver,
            client_id: "unauth-client".into(),
            clean_start: true,
            keep_alive: 30,
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"secret")),
            will: None,
            session_expiry_interval: 0,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => assert_eq!(ca.reason_code, expected_rc),
            other => panic!("expected Not Authorized CONNACK ({expected_rc:#x}), got {other:?}"),
        }
        assert!(
            cluster
                .kv
                .get(&ks.session_lease("unauth-client"))
                .await
                .unwrap()
                .is_none(),
            "rejected CONNECT must not write a session lease"
        );
    }

    // 2. MQTT-006: v5 client with `receive_maximum = 1` and `no_local = true`.
    let mut c_sub = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    c_sub
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "v5-flow-client".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            session_expiry_interval: 0,
            receive_maximum: Some(1),
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
        }))
        .await;
    assert!(matches!(
        c_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    c_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "room/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: true,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        c_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Publish from `v5-flow-client` itself at QoS 1 -> `no_local = true` must suppress echo!
    c_sub
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "room/self".into(),
            packet_id: Some(10),
            payload: Bytes::from_static(b"my-own-msg"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        c_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::PubAck(AckPacket { packet_id: 10, .. }))
    ));
    assert!(
        c_sub.recv(Duration::from_millis(200)).await.is_none(),
        "no_local = true must suppress self-published messages"
    );

    // Publish 3 QoS 1 messages from a different client on Broker 1 -> `receive_maximum = 1`
    // guarantees `c_sub` receives strictly 1 unacked PUBLISH at a time!
    let mut c_pub = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    c_pub.send(&connect_v5("other-pub", true, 0)).await;
    let _ = c_pub.recv(Duration::from_secs(3)).await;
    for i in 1u16..=3 {
        c_pub
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "room/alert".into(),
                packet_id: Some(i),
                payload: Bytes::from(format!("msg-{i}")),
                properties: PublishProperties::default(),
            }))
            .await;
        assert!(matches!(
            c_pub.recv(Duration::from_secs(3)).await,
            Some(Packet::PubAck(_))
        ));
    }

    // Receive #1, verify #2 is NOT sent while #1 is unacked!
    let mut received_payloads = Vec::new();
    for expected in 1..=3 {
        let p = match c_sub.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => p,
            other => panic!("expected PUBLISH #{expected}, got {other:?}"),
        };
        received_payloads.push(p.payload.clone());
        if expected < 3 {
            assert!(
                c_sub.recv(Duration::from_millis(120)).await.is_none(),
                "broker violated receive_maximum = 1 before PUBACK #{expected}"
            );
        }
        c_sub
            .send(&Packet::PubAck(AckPacket {
                packet_id: p.packet_id.unwrap(),
                reason_code: 0,
                reason_string: None,
            }))
            .await;
    }
    assert_eq!(received_payloads.len(), 3);

    cluster.stop().await;
}

/// Covers MQTT-007 (Kafka Produce `UnknownStream` retry after topic delete/recreate wakes MQTT
/// on `fresh_sid`, not the deleted stream id).
#[tokio::test]
#[serial]
async fn kafka_produce_stream_recreate_retry_wakes_mqtt() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // 1. Create `recreate.events`, prime Broker 2's catalog cache with a Produce, and subscribe MQTT.
    let mut sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5("recreate-sub", true, 0)).await;
    let _ = sub.recv(Duration::from_secs(3)).await;
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "recreate/events".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut kafka_b2 = RawKafkaClient::connect(b2.kafka_addr()).await;
    let make_produce = |val: &str| {
        let batch = encode_kafka_batch(&[(1_700_000_000_001, "k", val)], Compression::None);
        ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("recreate.events")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ])
    };
    let resp1: ProduceResponse = kafka_b2.call(ApiKey::Produce, 9, &make_produce("v1")).await;
    assert_eq!(resp1.responses[0].partition_responses[0].error_code, 0);
    match sub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.payload.as_ref(), b"v1");
            sub.send(&Packet::PubAck(AckPacket {
                packet_id: p.packet_id.unwrap(),
                reason_code: 0,
                reason_string: None,
            }))
            .await;
        }
        other => panic!("expected initial v1 publish, got {other:?}"),
    }

    // 2. Delete & recreate `recreate.events` on Broker 1 while Broker 2 still caches the old stream_id!
    b1.ctx
        .catalog
        .delete_topic_by_name("recreate.events")
        .await
        .unwrap();
    let _ = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("recreate.events")
        .await
        .unwrap();

    // 3. Produce on Broker 2 -> hits UnknownStream, retries on `fresh_sid`, and MUST wake MQTT on `fresh_sid`!
    let resp2: ProduceResponse = kafka_b2
        .call(ApiKey::Produce, 9, &make_produce("v2-fresh"))
        .await;
    assert_eq!(resp2.responses[0].partition_responses[0].error_code, 0);
    match sub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "recreate/events");
            assert_eq!(p.payload.as_ref(), b"v2-fresh");
        }
        other => panic!("expected recreated v2-fresh publish on MQTT, got {other:?}"),
    }

    cluster.stop().await;
}

/// Covers MQTT-008 (chunked Will cleanup on lease replace), MQTT-009 (QoS 2 dedup marker put
/// failure does not double-append and retain is not stored on failed publish), and MQTT-010
/// (two persistent filters sharing one generalized ATG stream do not rewind the shared cursor).
#[tokio::test]
#[serial]
async fn will_chunk_cleanup_qos2_marker_failure_and_shared_atg_cursors() {
    let faulty_kv = FaultyKvStore::new();
    // Threshold [100, 0]: depth 1 generalizes immediately so `shared/dev-1/t` and `shared/dev-2/t`
    // share ONE generalized ATG stream!
    let cluster = UnifiedTestCluster::start_with_kv(2, vec![100, 0], faulty_kv.clone()).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let ks = MqttKeyspace::new(&b1.ctx.config.cluster_id);

    // 1. MQTT-008: Connect with a 50 KiB chunked Will (> 32 KiB inline threshold, <= 65_535 u16 wire limit),
    // then reconnect with no Will -> 0 orphan chunks!
    let large_will: Bytes = (0..50_000).map(|i| (i % 251) as u8).collect();
    let mut w_cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    w_cli
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "will-chunk-client".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: "will/large".into(),
                payload: large_will,
                qos: QoS::AtLeastOnce,
                retain: false,
                delay_interval_secs: 0,
                message_expiry_interval_secs: None,
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
            session_expiry_interval: 0,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
        }))
        .await;
    let _ = w_cli.recv(Duration::from_secs(3)).await;
    assert!(
        !faulty_kv
            .scan_prefix(&ks.will_chunk_prefix(), 100)
            .await
            .unwrap()
            .is_empty()
    );

    // Reconnect same ClientID without a Will -> old chunks must be cleaned up!
    let mut w_cli2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    w_cli2.send(&connect_v5("will-chunk-client", true, 0)).await;
    let _ = w_cli2.recv(Duration::from_secs(3)).await;
    assert!(
        faulty_kv
            .scan_prefix(&ks.will_chunk_prefix(), 100)
            .await
            .unwrap()
            .is_empty(),
        "replacing chunked Will must delete all old will/chunk/ keys"
    );
    drop(w_cli);
    drop(w_cli2);

    // 2. MQTT-009: Fail QoS 2 dedup marker `kv.put` once -> returns error PUBREC, 0 appends, 0 retained!
    let q2_topic = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("qos2.fault")
        .await
        .unwrap();
    faulty_kv.arm_fail_put(b"sess/qos2_in/", 1);

    let mut q2_cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    q2_cli.send(&connect_v5("q2-fault-cli", false, 3600)).await;
    let _ = q2_cli.recv(Duration::from_secs(3)).await;
    let q2_pub = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: true,
        topic: "qos2/fault".into(),
        packet_id: Some(42),
        payload: Bytes::from_static(b"strict-once"),
        properties: PublishProperties::default(),
    });
    q2_cli.send(&q2_pub).await;
    match q2_cli.recv(Duration::from_secs(3)).await {
        Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::UNSPECIFIED_ERROR),
        other => panic!("expected error PUBREC on marker put failure, got {other:?}"),
    }
    let sid = q2_topic.stream_id_for_partition(0).unwrap();
    assert_eq!(
        b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1,
        0,
        "failed QoS 2 marker put must not append record"
    );
    assert!(
        faulty_kv
            .get(&ks.retained_key("qos2/fault"))
            .await
            .unwrap()
            .is_none(),
        "failed QoS 2 publish must not store retained message"
    );

    // Retry QoS 2 PUBLISH -> succeeds with EXACTLY 1 record in LakeStream + retained stored!
    q2_cli.send(&q2_pub).await;
    match q2_cli.recv(Duration::from_secs(3)).await {
        Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::SUCCESS),
        other => panic!("expected success PUBREC on retry, got {other:?}"),
    }
    q2_cli
        .send(&Packet::PubRel(AckPacket {
            packet_id: 42,
            reason_code: 0,
            reason_string: None,
        }))
        .await;
    assert!(matches!(
        q2_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(_))
    ));
    assert_eq!(b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1, 1);
    assert!(
        faulty_kv
            .get(&ks.retained_key("qos2/fault"))
            .await
            .unwrap()
            .is_some()
    );

    // 3. MQTT-010: Two persistent filters sharing ONE generalized ATG stream must not rewind cursor!
    let mut pub_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_c.send(&connect_v5("atg-cursor-pub", true, 0)).await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    // Pre-create the shared ATG stream with one historical message before subscribe.
    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "shared/dev-0/t".into(),
            packet_id: Some(1),
            payload: Bytes::from_static(b"pre"),
            properties: PublishProperties::default(),
        }))
        .await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    let mut psub = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    psub.send(&connect_v5("atg-persist-sub", false, 3600)).await;
    let _ = psub.recv(Duration::from_secs(3)).await;
    psub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "shared/dev-1/t".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = psub.recv(Duration::from_secs(3)).await;

    // Publish & ACK a live message on dev-1 (offset 1 -> cursor advances to 2).
    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "shared/dev-1/t".into(),
            packet_id: Some(2),
            payload: Bytes::from_static(b"dev1-online"),
            properties: PublishProperties::default(),
        }))
        .await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;
    match psub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.payload.as_ref(), b"dev1-online");
            psub.send(&Packet::PubAck(AckPacket {
                packet_id: p.packet_id.unwrap(),
                reason_code: 0,
                reason_string: None,
            }))
            .await;
        }
        other => panic!("expected dev1-online, got {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Subscribe to a second filter `shared/dev-2/t` on the SAME generalized ATG stream!
    psub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 2,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "shared/dev-2/t".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = psub.recv(Duration::from_secs(3)).await;

    // Disconnect cleanly, publish one offline message on each filter, reconnect on Broker 2!
    psub.send(&Packet::Disconnect(Default::default())).await;
    drop(psub);
    tokio::time::sleep(Duration::from_millis(80)).await;

    for (pid, topic, body) in [
        (3u16, "shared/dev-1/t", b"dev1-offline".as_slice()),
        (4u16, "shared/dev-2/t", b"dev2-offline".as_slice()),
    ] {
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: topic.into(),
                packet_id: Some(pid),
                payload: Bytes::copy_from_slice(body),
                properties: PublishProperties::default(),
            }))
            .await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;
    }

    let mut psub2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    psub2
        .send(&connect_v5("atg-persist-sub", false, 3600))
        .await;
    match psub2.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => assert!(ca.session_present),
        other => panic!("expected CONNACK(session_present=true), got {other:?}"),
    }

    let mut replayed = Vec::new();
    while let Some(Packet::Publish(p)) = psub2.recv(Duration::from_millis(400)).await {
        if let Some(pid) = p.packet_id {
            psub2
                .send(&Packet::PubAck(AckPacket {
                    packet_id: pid,
                    reason_code: 0,
                    reason_string: None,
                }))
                .await;
        }
        replayed.push((p.topic, p.payload));
    }
    assert_eq!(
        replayed.len(),
        2,
        "must replay only offline messages, got {replayed:?}"
    );
    assert!(replayed.contains(&("shared/dev-1/t".into(), Bytes::from_static(b"dev1-offline"))));
    assert!(replayed.contains(&("shared/dev-2/t".into(), Bytes::from_static(b"dev2-offline"))));

    cluster.stop().await;
}

/// Covers MQTT-004: a full subscriber delivery channel applies backpressure on QoS 1/2 instead
/// of silently dropping after marking the offset seen.
#[tokio::test]
#[serial]
async fn full_delivery_channel_applies_qos1_backpressure_without_drop() {
    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;
    let b1 = cluster.broker(0);

    // Register a local subscriber with a tiny 2-slot delivery channel.
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    b1.mqtt
        .local_subs()
        .subscribe(
            "bp/topic",
            protocol_mqtt::sub_trie::LocalSubscriber {
                client_id: "slow-sub".into(),
                session_epoch: 1,
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                sub_id: None,
                tx,
            },
        )
        .unwrap();

    // Publish 5 QoS 1 messages (> channel capacity 2) from a publisher client.
    let mut pub_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_c.send(&connect_v5("bp-pub", true, 0)).await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    for i in 1u16..=5 {
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "bp/topic".into(),
                packet_id: Some(i),
                payload: Bytes::from(format!("bp-{i}")),
                properties: PublishProperties::default(),
            }))
            .await;
        assert!(matches!(
            pub_c.recv(Duration::from_secs(3)).await,
            Some(Packet::PubAck(_))
        ));
    }

    // Hold consumer paused briefly so channel stays full at 2/2 while messages 3..5 backpressure.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Now drain all 5 QoS 1 deliveries — zero drops!
    let mut got = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while got.len() < 5 {
            if let Some(d) = rx.recv().await {
                got.push(d.payload);
            }
        }
    })
    .await
    .expect("all 5 QoS 1 deliveries must arrive after channel drains");
    assert_eq!(got.len(), 5);

    b1.mqtt.local_subs().unsubscribe_all("slow-sub");
    cluster.stop().await;
}
