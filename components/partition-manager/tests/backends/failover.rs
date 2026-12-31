use super::*;

pub(super) async fn exercise_auto_failover_with_forwarded_heartbeats(
    cluster: &str,
    nodes: Vec<PartitionManager>,
) -> (u64, u64) {
    use std::sync::Arc;
    let l_idx = leader(&nodes).await;
    let arcs: Vec<Arc<PartitionManager>> = nodes.into_iter().map(Arc::new).collect();
    // Pick a follower to prove forwarded Heartbeat RPCs reach the PM leader!
    let follower_idx = (l_idx + 1) % arcs.len();
    let ingress = Ingress::start(arcs[follower_idx].clone()).await;

    let term = arcs[l_idx].view().await.unwrap().term;
    let mut rev = 0u64;
    let s1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7941".into(),
    };
    let s2 = Server {
        id: 2,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7942".into(),
    };
    let s3 = Server {
        id: 3,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7943".into(),
    };
    rev = exec_ok(
        &arcs[l_idx],
        term,
        rev,
        Change::Bootstrap {
            table: TableId(1),
            partitions: vec![PartitionSpec {
                range: RangePartition {
                    id: PartitionId(10),
                    table: TableId(1),
                    lower: None,
                    upper: None,
                },
                generation: Uuid::new_v4(),
                binding: "file:///tmp/auto-failover-parity/10".into(),
                managed_failover: true,
            }],
        },
    )
    .await;
    for s in [&s1, &s2, &s3] {
        rev = exec_ok(&arcs[l_idx], term, rev, Change::Register(s.clone())).await;
    }
    rev = exec_ok(
        &arcs[l_idx],
        term,
        rev,
        Change::Assign {
            partition: PartitionId(10),
            expected_epoch: 0,
            server_id: s1.id,
            incarnation: s1.incarnation,
        },
    )
    .await;
    let init_op = arcs[l_idx].view().await.unwrap().catalog.pending[&10].operation;
    let sess1 = Uuid::new_v4();
    let sess2 = Uuid::new_v4();
    let sess3 = Uuid::new_v4();
    rev = exec_ok(
        &arcs[l_idx],
        term,
        rev,
        Change::Claim {
            partition: PartitionId(10),
            operation: init_op,
            session: sess1,
            incarnation: s1.incarnation,
        },
    )
    .await;
    let _ = exec_ok(
        &arcs[l_idx],
        term,
        rev,
        Change::Ready {
            session: sess1,
            recovery: None,
            partition: PartitionId(10),
            operation: init_op,
            epoch: 1,
            server_id: s1.id,
            incarnation: s1.incarnation,
        },
    )
    .await;

    let send_hb = |s: &Server, session: Uuid, domain: &str| {
        let cluster = cluster.to_string();
        let req = Request::Heartbeat {
            cluster,
            report: PsHeartbeat {
                server_id: s.id,
                incarnation: s.incarnation,
                session,
                endpoint: s.endpoint.clone(),
                ready: true,
                draining: false,
                failure_domain: domain.into(),
                storage_class: 2,
                replication_factor: 2,
                capacity_ranges: 8,
                hosted_ranges: 0,
                supports_managed_failover: true,
                ranges: vec![],
            },
        };
        let ingress = &ingress;
        async move {
            let reply = ingress.call(req, false).await;
            assert!(matches!(reply, Reply::HeartbeatAck { .. }), "got {reply:?}");
        }
    };

    // Initial heartbeats from all 3 servers via follower ingress!
    send_hb(&s1, sess1, "az-a").await;
    send_hb(&s2, sess2, "az-a").await;
    send_hb(&s3, sess3, "az-b").await;

    // Now S1 goes silent while S2 & S3 keep heartbeating -> PM leader automatically issues
    // BeginFailover + GrantFencing picking S3 (distinct az-b)!
    let pending_s3 = timeout(Duration::from_secs(10), async {
        loop {
            send_hb(&s2, sess2, "az-a").await;
            send_hb(&s3, sess3, "az-b").await;
            let cat = arcs[l_idx].view().await.unwrap().catalog;
            if let Some(p) = cat.pending.get(&10)
                && p.fencing
                && p.assignment.server_id == s3.id
            {
                return p.clone();
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .expect("PM did not auto-grant fencing to S3");
    assert_eq!(pending_s3.assignment.epoch, 2);
    assert_eq!(pending_s3.writer_token, 2);

    // S3 dies BEFORE Claim while S2 keeps heartbeating -> PM leader automatically executes
    // RetargetPending to S2 with a fresh operation and higher writer_token (3)!
    let pending_s2 = timeout(Duration::from_secs(10), async {
        loop {
            send_hb(&s2, sess2, "az-a").await;
            let cat = arcs[l_idx].view().await.unwrap().catalog;
            if let Some(p) = cat.pending.get(&10)
                && p.assignment.server_id == s2.id
            {
                return p.clone();
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .expect("PM did not auto-retarget unclaimed pending from S3 to S2");
    assert_ne!(pending_s2.operation, pending_s3.operation);
    assert_eq!(pending_s2.writer_token, 3);

    // S2 completes Claim -> RecordWalFence -> Ready!
    let view = arcs[l_idx].view().await.unwrap();
    let rev = exec_ok(
        &arcs[l_idx],
        view.term,
        view.catalog.map.revision,
        Change::Claim {
            partition: PartitionId(10),
            operation: pending_s2.operation,
            session: sess2,
            incarnation: s2.incarnation,
        },
    )
    .await;
    let rev = exec_ok(
        &arcs[l_idx],
        view.term,
        rev,
        Change::RecordWalFence {
            partition: PartitionId(10),
            operation: pending_s2.operation,
            session: sess2,
            fence: WalFenceEvidence {
                stream_id: 55,
                previous_epoch: 1,
                sealed_epoch: 2,
                committed_end: 20,
                writer_token: pending_s2.writer_token,
            },
        },
    )
    .await;
    let _ = exec_ok(
        &arcs[l_idx],
        view.term,
        rev,
        Change::Ready {
            session: sess2,
            recovery: Some(Recovery {
                stream_id: 55,
                previous_epoch: 1,
                sealed_epoch: 2,
                committed_end: 20,
                revision: 9,
                writer_token: pending_s2.writer_token,
                manifest_writer_epoch: pending_s2.writer_token,
                manifest_compactor_epoch: 2,
            }),
            partition: PartitionId(10),
            operation: pending_s2.operation,
            epoch: 2,
            server_id: s2.id,
            incarnation: s2.incarnation,
        },
    )
    .await;

    let final_cat = arcs[l_idx].view().await.unwrap().catalog;
    assert_eq!(final_cat.map.routes[&10].server_id, s2.id);
    assert_eq!(final_cat.map.routes[&10].epoch, 2);
    assert_eq!(final_cat.writer_tokens[&10], 3);
    assert_eq!(final_cat.recovery_floors[&10], 20);

    drop(ingress);
    for node in arcs {
        node.stop().await.unwrap();
    }
    (
        final_cat.map.routes[&10].epoch,
        final_cat.writer_tokens[&10],
    )
}
