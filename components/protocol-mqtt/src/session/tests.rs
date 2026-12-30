use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;

use crate::codec::{PublishProperties, QoS};
use crate::retained::ResolvedRetained;

use super::*;

#[tokio::test]
async fn fencing_drops_stalled_handler_before_it_can_start_a_retained_write() {
    let (started, fence) = oneshot::channel();
    let (resume, stalled) = oneshot::channel();
    let decision = {
        let handler = async {
            started.send(()).unwrap();
            stalled.await.unwrap();
            panic!("handler resumed after fencing");
        };
        tokio::pin!(handler);
        tokio::time::timeout(
            Duration::from_secs(1),
            serve_until_fenced(handler.as_mut(), async { fence.await.unwrap() }),
        )
        .await
        .expect("fence must not wait for the blocked handler")
    };
    assert_eq!(decision, None);
    assert!(resume.send(()).is_err());
}

#[tokio::test]
async fn serving_deadline_refreshes_then_fences_blocked_io() {
    let calls = AtomicU64::new(0);
    let wait = wait_for_fence(|| match calls.fetch_add(1, Ordering::Relaxed) {
        0 | 1 => Some(tokio::time::Instant::now() + Duration::from_millis(5)),
        _ => None,
    });
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    wait_for_fence(|| Some(tokio::time::Instant::now())).await;
}

#[test]
fn retained_replay_only_filters_matching_no_local_client() {
    let item = ResolvedRetained {
        topic: "status/client".into(),
        timestamp_ms: 123,
        revision: 5,
        payload: Bytes::from_static(b"offline"),
        meta: MqttRecordMetadata {
            publisher_client_id: Some("owner".into()),
            qos: 2,
            ..Default::default()
        },
    };
    assert!(retained_delivery(item.clone(), QoS::AtLeastOnce, &[], Some("owner")).is_none());
    for excluded in [None, Some("another")] {
        let result = retained_delivery(item.clone(), QoS::AtLeastOnce, &[7], excluded).unwrap();
        assert_eq!(
            result.publication.publisher_client_id.as_deref(),
            Some("owner")
        );
        assert_eq!(result.granted_qos, QoS::AtLeastOnce);
        assert_eq!(result.sub_ids_vec(), vec![7]);
        assert!(result.publication.meta.retain);
    }
}

#[test]
fn session_delivery_envelope_stays_compact_for_mpsc_blocks() {
    use std::mem::size_of;

    use crate::sub_trie::SharedPublication;

    assert!(
        size_of::<SessionDelivery>() <= 32,
        "SessionDelivery regressed to {} B",
        size_of::<SessionDelivery>()
    );
    assert!(
        size_of::<MqttFrameReader>() <= 64,
        "MqttFrameReader regressed to {} B",
        size_of::<MqttFrameReader>()
    );

    let shared = Arc::new(SharedPublication {
        topic: "a/b".into(),
        payload: Bytes::new(),
        meta: MqttRecordMetadata::default(),
        stream_origin: None,
        share_group: None,
        publisher_client_id: None,
        preencoded_v5_qos0: None,
    });
    let empty = SessionDelivery::from_sub_id(Arc::clone(&shared), QoS::AtMostOnce, false, None);
    assert!(!empty.has_sub_ids());
    assert!(empty.sub_ids_vec().is_empty());

    let mut one =
        SessionDelivery::from_sub_id(Arc::clone(&shared), QoS::AtLeastOnce, true, Some(42));
    assert!(one.has_sub_ids());
    assert_eq!(one.sub_ids_vec(), vec![42]);
    assert_eq!(one.take_sub_ids(), vec![42]);
    assert!(!one.has_sub_ids());

    let mut many =
        SessionDelivery::from_sub_ids(Arc::clone(&shared), QoS::ExactlyOnce, false, vec![1, 2, 3]);
    assert!(many.has_sub_ids());
    assert_eq!(many.sub_ids_vec(), vec![1, 2, 3]);
    assert_eq!(many.take_sub_ids(), vec![1, 2, 3]);
    assert!(!many.has_sub_ids());
}

#[test]
fn delayed_kick_and_teardown_cannot_remove_a_recreated_socket() {
    let active = ActiveSessions::default();
    let old = SocketId {
        broker_id: 1,
        incarnation_id: 1,
        conn_id: 2,
    };
    let mut displaced = active.register("client".into(), 10, old).unwrap();
    let current = SocketId { conn_id: 3, ..old };
    let mut registered = active.register("client".into(), 11, current).unwrap();
    assert_eq!(displaced.try_recv().unwrap(), reason::SESSION_TAKEN_OVER);
    // Delayed registration with lower KV revision is refused without displacing current!
    assert!(active.register("client".into(), 10, old).is_none());
    for stale in [
        old,
        SocketId {
            incarnation_id: 2,
            ..current
        },
    ] {
        assert!(
            active
                .remove("client", stale, || panic!("stale cleanup"))
                .is_none()
        );
        assert!(
            active
                .if_current("client", stale, || panic!("stale subscribe"))
                .is_none()
        );
    }
    assert_eq!(active.if_current("client", current, || 1), Some(1));
    active
        .remove("client", current, || ())
        .unwrap()
        .send(reason::SESSION_TAKEN_OVER)
        .unwrap();
    assert_eq!(registered.try_recv().unwrap(), reason::SESSION_TAKEN_OVER);
}

#[test]
fn retry_properties_saturate_elapsed_expiry_at_zero_per_mqtt_4_3_3_7() {
    let meta = MqttRecordMetadata {
        qos: 2,
        expiry_at_ms: Some(10_000),
        content_type: Some("application/json".into()),
        ..Default::default()
    };
    // Before onward delivery: expired message returns None ([MQTT-3.3.2-5]).
    assert!(PublishProperties::from_record_metadata(&meta, 10_000).is_none());
    assert!(PublishProperties::from_record_metadata(&meta, 15_000).is_none());

    // Already-sent PublishSent retry: MUST NOT apply expiry ([MQTT-4.3.3-7]); saturates at 0.
    let retry_expired = PublishProperties::from_record_metadata_for_retry(&meta, 15_000);
    assert_eq!(retry_expired.message_expiry_interval, Some(0));
    assert_eq!(
        retry_expired.content_type.as_deref(),
        Some("application/json")
    );

    // Unexpired retry decrements remaining seconds cleanly ([MQTT-3.3.2-6]).
    let retry_live = PublishProperties::from_record_metadata_for_retry(&meta, 7_500);
    assert_eq!(retry_live.message_expiry_interval, Some(3));
}
