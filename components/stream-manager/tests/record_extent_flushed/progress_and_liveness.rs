//! Scenarios 13–15: CARBON-006 batched progress across >256 rows, CARBON-013
//! same-addr multi-`node_id` heartbeat/revival races, and declarative `Epoch(0)`
//! stream creation & initial allocation on MySQL.

use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentProgressEntry, Offset, StorageClass, TimestampType,
};
use stream_manager::metadata::{
    ExtentBounds, InitialActivation, InitialExtentAllocation, MetadataStore, StreamSpec,
};

use crate::{get_extent, setup_stream_with_active_extent};

pub(crate) async fn run(store: &MetadataStore) {
    // ── Scenario 13: CARBON-006 — batched record_extent_progress_batch across >256 rows ──
    let mut batch_streams = Vec::with_capacity(270);
    for i in 0..270u32 {
        let (sid, eid, ep) =
            setup_stream_with_active_extent(store, &format!("scenario13-batch-{i}")).await;
        batch_streams.push((sid, eid, ep));
    }
    // Seal the last stream so we verify Sealed extents are never mutated by progress batches.
    let (sealed_sid, sealed_eid, sealed_ep) = batch_streams[269];
    assert!(
        store
            .record_extent_sealed(
                sealed_sid,
                sealed_ep,
                sealed_eid,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 10,
                    ..Default::default()
                },
                ExtentId(0),
                None,
            )
            .await
            .unwrap()
    );

    let entries: Vec<ExtentProgressEntry> = batch_streams
        .iter()
        .enumerate()
        .map(|(idx, &(sid, eid, ep))| ExtentProgressEntry {
            stream_id: sid,
            // Entry 268 uses a wrong epoch -> must be ignored!
            epoch: if idx == 268 { Epoch(99) } else { ep },
            extent_id: eid,
            current_offset: Offset(100 + idx as u64),
        })
        .collect();
    store
        .record_extent_progress_batch(&entries)
        .await
        .expect("record_extent_progress_batch");

    assert_eq!(
        get_extent(store, batch_streams[0].0, batch_streams[0].1)
            .await
            .end_offset,
        100
    );
    assert_eq!(
        get_extent(store, batch_streams[267].0, batch_streams[267].1)
            .await
            .end_offset,
        367
    );
    assert_eq!(
        get_extent(store, batch_streams[268].0, batch_streams[268].1)
            .await
            .end_offset,
        0,
        "wrong-epoch progress entry must be ignored"
    );
    assert_eq!(
        get_extent(store, sealed_sid, sealed_eid).await.end_offset,
        10,
        "Sealed extent must not be modified by progress batch"
    );

    // Lower offset regression attempt on entry 0 (50 < 100) must be a no-op.
    store
        .record_extent_progress_batch(&[ExtentProgressEntry {
            stream_id: batch_streams[0].0,
            epoch: batch_streams[0].2,
            extent_id: batch_streams[0].1,
            current_offset: Offset(50),
        }])
        .await
        .unwrap();
    assert_eq!(
        get_extent(store, batch_streams[0].0, batch_streams[0].1)
            .await
            .end_offset,
        100
    );

    // ── Scenario 14: CARBON-013 — same-addr multi-node_id races in update_heartbeat & is_node_alive_by_addr ──
    let shared_addr = "127.0.0.1:41301";
    store
        .register_node_with_incarnation(
            "carbon013-node-a",
            shared_addr,
            100,
            "rack-a",
            "az-a",
            1001,
        )
        .await
        .expect("register node-a");
    // Re-registering a fresh node_id on the exact same addr supersedes node-a (marks it Dead).
    store
        .register_node_with_incarnation(
            "carbon013-node-b",
            shared_addr,
            100,
            "rack-a",
            "az-a",
            1002,
        )
        .await
        .expect("register node-b");

    // Late heartbeat from superseded node-a must NOT revive node-a while node-b owns shared_addr!
    store
        .update_heartbeat("carbon013-node-a")
        .await
        .expect("late heartbeat from node-a must not error");

    assert!(
        store
            .is_node_alive_by_addr(shared_addr)
            .await
            .expect("is_node_alive_by_addr"),
        "CARBON-013: is_node_alive_by_addr must return true when node-b is Alive despite older Dead node-a"
    );

    let alive_at_addr: Vec<_> = store
        .get_alive_nodes()
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.addr == shared_addr)
        .collect();
    assert_eq!(
        alive_at_addr.len(),
        1,
        "CARBON-013: only one Alive node_id may exist per addr: {alive_at_addr:?}"
    );
    assert_eq!(alive_at_addr[0].node_id, "carbon013-node-b");

    // Attach shared_addr to a stream replica and confirm get_replicas_with_liveness
    // returns exactly 1 row (no duplicate JOIN fanout!).
    let s14_spec = StreamSpec {
        name: "scenario14-same-addr",
        replication_factor: 1,
        storage_class: StorageClass::Memory,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    };
    let (s14, _e14, _) = store
        .create_stream_with_initial_extent(
            &s14_spec,
            0,
            &[(shared_addr.to_string(), 0)],
            Epoch(1),
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    let reps14 = store
        .get_replicas_with_liveness(s14, Epoch(1))
        .await
        .unwrap();
    assert_eq!(reps14.len(), 1);
    assert!(reps14[0].is_alive);

    // If node-b is transiently marked Dead (e.g. brief GC pause) and NO other Alive node
    // owns shared_addr, node-b's own heartbeat MUST still restore it to Alive.
    store
        .mark_node_dead("carbon013-node-b")
        .await
        .expect("mark node-b dead");
    assert!(
        !store.is_node_alive_by_addr(shared_addr).await.unwrap(),
        "is_node_alive_by_addr must be false when all rows for addr are Dead"
    );
    store
        .update_heartbeat("carbon013-node-b")
        .await
        .expect("revive node-b via heartbeat");
    assert!(
        store.is_node_alive_by_addr(shared_addr).await.unwrap(),
        "node-b must revive when no other Alive node owns shared_addr"
    );

    // Concurrent heartbeats across multiple Alive nodes + a superseded Dead peer
    // must never deadlock in InnoDB and must never revive the superseded node.
    store
        .register_node_with_incarnation(
            "carbon013-peer-1",
            "127.0.0.1:41302",
            100,
            "rack-a",
            "az-a",
            1003,
        )
        .await
        .expect("register peer-1");
    store
        .register_node_with_incarnation(
            "carbon013-peer-2",
            "127.0.0.1:41303",
            100,
            "rack-a",
            "az-a",
            1004,
        )
        .await
        .expect("register peer-2");

    for _ in 0..30 {
        let (r1, r2, r3, r4) = tokio::join!(
            store.update_heartbeat("carbon013-node-a"),
            store.update_heartbeat("carbon013-node-b"),
            store.update_heartbeat("carbon013-peer-1"),
            store.update_heartbeat("carbon013-peer-2"),
        );
        r1.expect("concurrent superseded heartbeat must not deadlock");
        r2.expect("concurrent node-b heartbeat must not deadlock");
        r3.expect("concurrent peer-1 heartbeat must not deadlock");
        r4.expect("concurrent peer-2 heartbeat must not deadlock");
    }

    let alive_after_concurrent: Vec<_> = store
        .get_alive_nodes()
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.addr == shared_addr)
        .collect();
    assert_eq!(
        alive_after_concurrent.len(),
        1,
        "superseded node-a must not revive under concurrent heartbeats: {alive_after_concurrent:?}"
    );
    assert_eq!(alive_after_concurrent[0].node_id, "carbon013-node-b");

    // Concurrent revival race when both same-addr rows are Dead: must serialize
    // without deadlock and leave exactly one Alive node_id on shared_addr.
    store
        .mark_node_dead("carbon013-node-b")
        .await
        .expect("mark node-b dead for concurrent revival");
    let (ra, rb) = tokio::join!(
        store.update_heartbeat("carbon013-node-a"),
        store.update_heartbeat("carbon013-node-b"),
    );
    ra.expect("concurrent revival node-a must not deadlock");
    rb.expect("concurrent revival node-b must not deadlock");
    let alive_after_revival: Vec<_> = store
        .get_alive_nodes()
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.addr == shared_addr)
        .collect();
    assert_eq!(
        alive_after_revival.len(),
        1,
        "concurrent same-addr revival must leave exactly one Alive node_id: {alive_after_revival:?}"
    );

    // ── Scenario 15: Declarative Epoch(0) stream creation & initial allocation on MySQL ──
    let (s15, tr15_0) = store
        .create_stream(
            "scenario15-declarative",
            1,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(store.get_stream_epoch(s15).await.unwrap(), Epoch(0));
    assert_eq!(tr15_0.epoch, Epoch(0));
    assert!(tr15_0.new_extent_id.is_none());
    assert!(
        store
            .get_streams_without_mutable_extent()
            .await
            .unwrap()
            .iter()
            .all(|s| s.stream_id != s15),
        "Epoch(0) declarative stream must not appear in SealedOnly scan"
    );

    match store
        .allocate_initial_extent(s15, &[(shared_addr.to_string(), 0)])
        .await
        .unwrap()
    {
        InitialExtentAllocation::Allocated {
            epoch,
            extent_id,
            allocated,
        } => {
            assert_eq!(epoch, Epoch(1));
            assert_eq!(extent_id, ExtentId(1));
            assert_eq!(allocated.transition.epoch, Epoch(1));
            assert_eq!(allocated.transition.new_extent_id, Some(ExtentId(1)));
        }
        other => panic!("expected Allocated, got {other:?}"),
    }
    assert!(matches!(
        store
            .allocate_initial_extent(s15, &[(shared_addr.to_string(), 0)])
            .await
            .unwrap(),
        InitialExtentAllocation::AlreadyAllocated {
            current_epoch: Epoch(1)
        }
    ));
    let targets15 = store.get_stream_cleanup_targets(s15).await.unwrap();
    assert_eq!(targets15.alive_replica_addrs, vec![shared_addr.to_string()]);
    store.delete_stream(s15).await.unwrap();
    assert!(
        store
            .get_stream_by_name("scenario15-declarative")
            .await
            .unwrap()
            .is_none()
    );
}
