use super::*;

/// M5 parity + controller-change-during-each-move-phase test executed identically on MySQL and
/// OpenRaft backends:
/// - Hosts ranges from two tables (`TableId(1)` and `TableId(2)`) on PS-1.
/// - Forces a PM leadership change after `BeginMove`, after `Release`, and after `Claim`.
/// - Verifies stale terms, wrong/reused incarnations, and stale epochs are rejected while
///   Table 2's unrelated assignment stays intact across every phase.
pub(super) async fn exercise_move_phases_across_leader_changes<F, Fut>(
    mut nodes: Vec<PartitionManager>,
    mut replace_stopped: F,
) -> (u64, u64)
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = PartitionManager>,
{
    // Initial bootstrap of two distinct tables + two servers on Leader 1.
    let l1_idx = leader(&nodes).await;
    let mut term = nodes[l1_idx].view().await.unwrap().term;
    let mut rev = 0u64;

    for (tid, pid) in [(1u32, 10u64), (2u32, 20u64)] {
        rev = exec_ok(
            &nodes[l1_idx],
            term,
            rev,
            Change::Bootstrap {
                table: TableId(tid),
                partitions: vec![PartitionSpec {
                    range: RangePartition {
                        id: PartitionId(pid),
                        table: TableId(tid),
                        lower: None,
                        upper: None,
                    },
                    generation: Uuid::from_u128(pid.into()),
                    binding: format!("file:///tmp/m5-parity/{pid}"),
                    managed_failover: false,
                }],
            },
        )
        .await;
    }

    let inc1 = Uuid::new_v4();
    let inc2 = Uuid::new_v4();
    let ps1 = Server {
        id: 1,
        incarnation: inc1,
        endpoint: "127.0.0.1:7981".into(),
    };
    let ps2 = Server {
        id: 2,
        incarnation: inc2,
        endpoint: "127.0.0.1:7982".into(),
    };
    rev = exec_ok(&nodes[l1_idx], term, rev, Change::Register(ps1.clone())).await;
    rev = exec_ok(&nodes[l1_idx], term, rev, Change::Register(ps2.clone())).await;

    // Activate both Table 1 (pid 10) and Table 2 (pid 20) on PS-1.
    let s1 = Uuid::new_v4();
    for pid in [10u64, 20u64] {
        rev = exec_ok(
            &nodes[l1_idx],
            term,
            rev,
            Change::Assign {
                partition: PartitionId(pid),
                expected_epoch: 0,
                server_id: 1,
                incarnation: inc1,
            },
        )
        .await;
        let op = nodes[l1_idx].view().await.unwrap().catalog.pending[&pid].operation;
        rev = exec_ok(
            &nodes[l1_idx],
            term,
            rev,
            Change::Claim {
                partition: PartitionId(pid),
                operation: op,
                session: s1,
                incarnation: inc1,
            },
        )
        .await;
        rev = exec_ok(
            &nodes[l1_idx],
            term,
            rev,
            Change::Ready {
                partition: PartitionId(pid),
                epoch: 1,
                server_id: 1,
                incarnation: inc1,
                session: s1,
                operation: op,
                recovery: None,
            },
        )
        .await;
    }

    // Phase 1: BeginMove on Table 1 (pid 10) PS-1 -> PS-2, then kill Leader 1!
    rev = exec_ok(
        &nodes[l1_idx],
        term,
        rev,
        Change::BeginMove {
            partition: PartitionId(10),
            expected_epoch: 1,
            target: 2,
            incarnation: inc2,
        },
    )
    .await;
    let move_op = nodes[l1_idx].view().await.unwrap().catalog.transfers[&10].operation;
    assert!(
        nodes[l1_idx]
            .view()
            .await
            .unwrap()
            .catalog
            .map
            .routes
            .contains_key(&20),
        "moving table 1 range must leave table 2 assignment intact"
    );

    // Stop Leader 1 and elect Leader 2.
    let stale_term_1 = term;
    nodes.remove(l1_idx).stop().await.unwrap();
    let l2_idx = leader(&nodes).await;
    let v2 = nodes[l2_idx].view().await.unwrap();
    assert!(v2.term > stale_term_1);
    assert_eq!(v2.catalog.map.revision, rev);
    term = v2.term;

    // Stale term must be rejected on Leader 2.
    assert_eq!(
        nodes[l2_idx]
            .execute(Command {
                term: stale_term_1,
                request: Uuid::new_v4(),
                expected_revision: rev,
                change: Change::Release {
                    partition: PartitionId(10),
                    operation: move_op,
                    session: s1,
                    revision: 42,
                },
            })
            .await
            .unwrap(),
        Err(Rejection::StaleTerm)
    );

    // Phase 2: Release on Leader 2, then bring back node slot 0 and kill Leader 2!
    rev = exec_ok(
        &nodes[l2_idx],
        term,
        rev,
        Change::Release {
            partition: PartitionId(10),
            operation: move_op,
            session: s1,
            revision: 42,
        },
    )
    .await;
    let restored = replace_stopped(l1_idx).await;
    nodes.push(restored);
    let stale_term_2 = term;
    nodes.remove(l2_idx).stop().await.unwrap();
    let l3_idx = leader(&nodes).await;
    let v3 = nodes[l3_idx].view().await.unwrap();
    assert!(v3.term > stale_term_2);
    assert_eq!(v3.catalog.map.revision, rev);
    term = v3.term;

    // Wrong / reused-address previous boot incarnation cannot Claim pid 10!
    let s2 = Uuid::new_v4();
    assert_eq!(
        nodes[l3_idx]
            .execute(Command {
                term,
                request: Uuid::new_v4(),
                expected_revision: rev,
                change: Change::Claim {
                    partition: PartitionId(10),
                    operation: move_op,
                    session: s2,
                    incarnation: Uuid::new_v4(),
                },
            })
            .await
            .unwrap(),
        Err(Rejection::StaleAssignment)
    );

    // Phase 3: Real PS-2 Claims on Leader 3, then kill Leader 3!
    rev = exec_ok(
        &nodes[l3_idx],
        term,
        rev,
        Change::Claim {
            partition: PartitionId(10),
            operation: move_op,
            session: s2,
            incarnation: inc2,
        },
    )
    .await;
    let stale_term_3 = term;
    nodes.remove(l3_idx).stop().await.unwrap();
    let l4_idx = leader(&nodes).await;
    let v4 = nodes[l4_idx].view().await.unwrap();
    assert!(v4.term > stale_term_3);
    assert_eq!(v4.catalog.map.revision, rev);
    term = v4.term;

    // Stale epoch Ready rejected on Leader 4.
    assert_eq!(
        nodes[l4_idx]
            .execute(Command {
                term,
                request: Uuid::new_v4(),
                expected_revision: rev,
                change: Change::Ready {
                    partition: PartitionId(10),
                    epoch: 1,
                    server_id: 2,
                    incarnation: inc2,
                    session: s2,
                    operation: move_op,
                    recovery: None,
                },
            })
            .await
            .unwrap(),
        Err(Rejection::StaleAssignment)
    );

    // Valid Ready publishes epoch 2 route on PS-2!
    rev = exec_ok(
        &nodes[l4_idx],
        term,
        rev,
        Change::Ready {
            partition: PartitionId(10),
            epoch: 2,
            server_id: 2,
            incarnation: inc2,
            session: s2,
            operation: move_op,
            recovery: Some(Recovery {
                stream_id: 99,
                previous_epoch: 1,
                sealed_epoch: 2,
                committed_end: 50,
                revision: 42,
                writer_token: 0,
                manifest_writer_epoch: 0,
                manifest_compactor_epoch: 0,
            }),
        },
    )
    .await;

    let final_catalog = nodes[l4_idx].view().await.unwrap().catalog;
    assert_eq!(final_catalog.map.routes[&10].server_id, 2);
    assert_eq!(final_catalog.map.routes[&10].epoch, 2);
    assert_eq!(final_catalog.map.routes[&20].server_id, 1);
    assert_eq!(final_catalog.map.routes[&20].epoch, 1);

    for node in nodes {
        node.stop().await.unwrap();
    }
    (rev, final_catalog.map.routes[&10].epoch)
}
