use super::*;

#[test]
fn registration_expires_without_a_heartbeat_and_rejects_late_replies() {
    let start = Instant::now();
    let ttl = Duration::from_secs(3);
    let mut reg = Registration::renewed(start, ttl);
    assert_eq!(reg.deadline(start), Some(start + ttl));
    assert_eq!(reg.deadline(start + ttl), None);
    reg = Registration::InvalidatedAt(start + ttl);
    reg.renew(start + Duration::from_secs(1), ttl);
    assert_eq!(reg.deadline(start + ttl), None);
    let renewed = start + ttl + Duration::from_secs(1);
    reg.renew(renewed, ttl);
    assert_eq!(reg.deadline(renewed), Some(renewed + ttl));
}

#[tokio::test]
#[ignore = "requires an isolated MYSQL_DATABASE"]
async fn stale_live_snapshot_cannot_keep_serving_after_database_loss() {
    let store =
        BrokerMetadataStore::connect(&crate::config::BrokerConfig::default().mysql_url(), 3)
            .await
            .unwrap();
    store.migrate().await.unwrap();
    let registry = BrokerRegistry::start(
        store.clone(),
        BrokerRegistryConfig {
            cluster_id: "registration-test".into(),
            configured_broker_id: 702,
            advertise_host: "localhost".into(),
            ports: BoundBrokerPorts::default(),
            ps_endpoint: String::new(),
            sqs_enabled: false,
            rack: String::new(),
            heartbeat_interval: Duration::from_millis(50),
            broker_ttl: Duration::from_millis(500),
        },
    )
    .await
    .unwrap();
    assert!(registry.is_registered_alive());
    store.pool().close().await;
    assert!(registry.refresh_now().await.is_err());
    let deadline = registry.registration_deadline().unwrap();
    tokio::time::sleep_until(deadline).await;
    assert!(registry.find_broker(registry.local().broker_id).is_some());
    assert!(!registry.is_registered_alive());
    assert!(!registry.is_controller());
    registry.stop().await;
}

#[tokio::test]
#[ignore = "requires an isolated MYSQL_DATABASE"]
async fn incarnation_death_survives_replacements_and_retries_until_unreferenced() {
    let store =
        BrokerMetadataStore::connect(&crate::config::BrokerConfig::default().mysql_url(), 3)
            .await
            .unwrap();
    store.migrate().await.unwrap();
    let id = 701;
    let first = generate_incarnation_id();
    let second = generate_incarnation_id();
    let ttl = Some(Duration::from_secs(60));
    let register = |inc| {
        upsert_broker_node(
            &store,
            id,
            "localhost",
            BoundBrokerPorts::default(),
            "",
            false,
            "",
            inc,
        )
    };
    register(first).await.unwrap();
    assert_eq!(mark_dead(&store, id, first, ttl).await.unwrap(), None);
    sqlx::query(
        "UPDATE broker_node SET last_heartbeat = NOW(3) - INTERVAL 2 MINUTE WHERE broker_id = ?",
    )
    .bind(id)
    .execute(store.pool())
    .await
    .unwrap();
    let death = mark_dead(&store, id, first, ttl).await.unwrap().unwrap();
    assert!(!update_broker_heartbeat(&store, id, first).await.unwrap());
    register(second).await.unwrap();
    register(generate_incarnation_id()).await.unwrap();
    let mut tx = store.pool().begin().await.unwrap();
    assert_eq!(
        owner_death_ms(&mut tx, id, first).await.unwrap(),
        Some(death)
    );
    let replaced = owner_death_ms(&mut tx, id, second).await.unwrap().unwrap();
    assert!(replaced >= death);
    tx.commit().await.unwrap();
    assert_eq!(
        mark_dead(&store, id, second, None).await.unwrap(),
        Some(replaced)
    );

    // One active owner passed in `active_owners` keeps the death record
    // alive, even past the history retention interval.
    assert_eq!(
        mark_dead(&store, id, first, ttl).await.unwrap(),
        Some(death)
    );
    sqlx::query(
        "UPDATE broker_incarnation_death SET died_at_ms = 1
                 WHERE broker_id = ? AND incarnation_id IN (?, ?)",
    )
    .bind(id)
    .bind(first)
    .bind(second)
    .execute(store.pool())
    .await
    .unwrap();
    let active = std::collections::HashSet::from([(id, first)]);
    gc_incarnation_deaths_except(&store, &active).await.unwrap();
    let retained: Vec<u64> = sqlx::query_scalar(
        "SELECT incarnation_id FROM broker_incarnation_death WHERE broker_id = ? AND incarnation_id IN (?, ?)",
    ).bind(id).bind(first).bind(second).fetch_all(store.pool()).await.unwrap();
    assert_eq!(retained, vec![first]);
    gc_incarnation_deaths_except(&store, &std::collections::HashSet::new())
        .await
        .unwrap();
    let gone: Option<u64> = sqlx::query_scalar(
        "SELECT died_at_ms FROM broker_incarnation_death WHERE broker_id = ? AND incarnation_id = ?",
    ).bind(id).bind(first).fetch_optional(store.pool()).await.unwrap();
    assert_eq!(gone, None);
}

#[test]
fn rendezvous_distribution_is_deterministic_and_balanced() {
    let brokers = [1, 2, 3];
    let mut counts = [0usize; 3];
    for i in 0..300 {
        let key = format!("group-{i}");
        let winner = brokers
            .iter()
            .copied()
            .max_by_key(|&id| (rendezvous_score(key.as_bytes(), id), id))
            .unwrap();
        counts[(winner - 1) as usize] += 1;
        let winner2 = brokers
            .iter()
            .copied()
            .max_by_key(|&id| (rendezvous_score(key.as_bytes(), id), id))
            .unwrap();
        assert_eq!(winner, winner2);
    }
    for c in counts {
        assert!(c > 60 && c < 140, "imbalanced counts: {counts:?}");
    }
}

fn broker(broker_id: i32, kafka_port: u16) -> BrokerNodeInfo {
    BrokerNodeInfo {
        broker_id,
        host: "localhost".into(),
        kafka_port,
        mqtt_port: 1883,
        mesh_port: 9000,
        ps_endpoint: String::new(),
        sqs_enabled: false,
        rack: String::new(),
        incarnation_id: 1,
    }
}

#[test]
fn sqs_affinity_peer_resolution_requires_remote_enabled_listener_with_mesh_port() {
    let mut ps_only = broker(2, 0);
    ps_only.ps_endpoint = "10.0.0.2:7921".into();
    ps_only.sqs_enabled = false;

    let mut no_mesh = broker(3, 0);
    no_mesh.ps_endpoint = "10.0.0.3:7921".into();
    no_mesh.sqs_enabled = true;
    no_mesh.mesh_port = 0;

    let mut peer = broker(4, 0);
    peer.host = "10.0.0.4".into();
    peer.mesh_port = 9093;
    peer.ps_endpoint = "10.0.0.4:7921".into();
    peer.sqs_enabled = true;

    let live = [broker(1, 0), ps_only, no_mesh, peer];
    assert_eq!(find_sqs_affinity_peer(&live, 1, "10.0.0.2:7921"), None);
    assert_eq!(find_sqs_affinity_peer(&live, 1, "10.0.0.3:7921"), None);
    assert_eq!(find_sqs_affinity_peer(&live, 4, "10.0.0.4:7921"), None);
    assert_eq!(
        find_sqs_affinity_peer(&live, 1, "10.0.0.4:7921"),
        Some((4, "10.0.0.4:9093".to_string()))
    );
}

#[test]
fn kafka_eligibility_excludes_disabled_nodes_from_discovery_and_affinity() {
    let live = [broker(1, 0), broker(2, 9092), broker(3, 0)];
    let kafka = KafkaBrokers::new(&live);
    assert_eq!(kafka.iter().collect::<Vec<_>>(), [&live[1]]);
    for i in 0..32 {
        assert_eq!(kafka.owner_for_group(&format!("group-{i}")), Some(&live[1]));
        assert_eq!(kafka.owner_for_partition(Uuid::nil(), i), Some(&live[1]));
    }
}

#[test]
fn kafka_eligibility_no_candidates_means_no_owner() {
    let disabled = [broker(1, 0)];
    for live in [&disabled[..], &[]] {
        let kafka = KafkaBrokers::new(live);
        assert_eq!(kafka.owner_for_group("group"), None);
        assert_eq!(kafka.owner_for_partition(Uuid::nil(), 0), None);
    }
}

#[test]
fn kafka_eligibility_advertise_override_requires_a_bound_listener() {
    assert_eq!(crate::advertised_kafka_port(0, Some(19092)), 0);
    assert_eq!(crate::advertised_kafka_port(9092, Some(19092)), 19092);
    assert_eq!(crate::advertised_kafka_port(9092, None), 9092);
}
