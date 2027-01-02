use super::*;

#[test]
fn rendezvous_selection_filters_kafka_ineligible_peers_and_picks_deterministic_winner() {
    let peers = vec![
        BrokerNodeInfo {
            broker_id: 1,
            host: "10.0.0.1".into(),
            kafka_port: 0, // SQS/MQTT-only
            mqtt_port: 1883,
            mesh_port: 9093,
            ps_endpoint: "10.0.0.1:7921".into(),
            sqs_enabled: true,
            rack: String::new(),
            incarnation_id: 10,
        },
        BrokerNodeInfo {
            broker_id: 2,
            host: "10.0.0.2".into(),
            kafka_port: 9092,
            mqtt_port: 0,
            mesh_port: 9093,
            ps_endpoint: "10.0.0.2:7921".into(),
            sqs_enabled: false,
            rack: String::new(),
            incarnation_id: 20,
        },
    ];
    let kb = KafkaBrokers::new(&peers);
    assert_eq!(kb.owner_for_group("cg-1").unwrap().broker_id, 2);
    assert_eq!(
        find_sqs_affinity_peer(&peers, 2, "10.0.0.1:7921"),
        Some((1, "10.0.0.1:9093".into()))
    );
    assert_eq!(find_sqs_affinity_peer(&peers, 1, "10.0.0.2:7921"), None);
}

#[test]
fn registration_deadline_does_not_revive_after_invalidation() {
    let t0 = Instant::now();
    let ttl = Duration::from_secs(10);
    let mut reg = Registration::renewed(t0, ttl);
    assert!(reg.deadline(t0).is_some());
    reg = Registration::InvalidatedAt(t0 + Duration::from_secs(2));
    // A renewal started BEFORE the invalidation must not revive the lease.
    reg.renew(t0 + Duration::from_secs(1), ttl);
    assert!(reg.deadline(t0 + Duration::from_secs(2)).is_none());
}
