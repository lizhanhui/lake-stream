use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_seal_on_absent_stream_fences_delayed_forward_init_and_forward() {
    // Regression test for ISSUE-001 (P0):
    // SM fallback-seals an absent Secondary at epoch 0. Delayed old-epoch
    // ForwardInitExtent and Forward frames must be rejected (no stream created,
    // no Watermark returned), repeated seals remain idempotent, and epoch 1 succeeds.
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(401);

    // 1. Fallback seal Prepare + Commit on absent Secondary for epoch 0.
    // Under Pillar 2, absent stream returns UnknownStream error AND still fences epoch 0.
    let prep = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 1,
                    stream_id,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(prep.is_error_response());
    assert_eq!(prep.error_code(), ErrorCode::UnknownStream as u16);
    let commit = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 2,
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit.is_error_response());

    // Repeated Prepare on absent stream must keep failing closed with UnknownStream.
    let prep2 = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(prep2.is_error_response());
    assert_eq!(prep2.error_code(), ErrorCode::UnknownStream as u16);

    // 2. Delayed ForwardInitExtent + Forward for sealed epoch 0 MUST be rejected.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id: ExtentId(1),
                epoch: Epoch(0),
                start_offset: Offset(0),
                extent_capacity: 4096,
                cache_extents: 4,
                min_extent_capacity: 4096,
                max_extent_capacity: 8192,
                extent_growth_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ))
        .await;
    assert!(
        store.streams.pin().get(&stream_id).is_none(),
        "delayed ForwardInitExtent for sealed epoch 0 must not create stream"
    );
    let wm = store
        .handle_forward(Frame::new(
            VariableHeader::Forward {
                stream_id,
                extent_id: ExtentId(1),
                epoch: Epoch(0),
                offset: Offset(0),
                byte_pos: 0,
                offset_span: 1,
                timestamp_ms: 1000,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"stale-write")),
        ))
        .await;
    assert!(
        wm.is_none(),
        "delayed Forward for sealed epoch 0 must never produce a Watermark ACK"
    );

    // 3. New epoch 1 RegisterExtent(role=1) + Forward succeeds normally.
    let reg1 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(2), Epoch(1), Offset(0), 4096);
    assert!(!reg1.is_error_response());
    let wm1 = store
        .handle_forward(Frame::new(
            VariableHeader::Forward {
                stream_id,
                extent_id: ExtentId(2),
                epoch: Epoch(1),
                offset: Offset(0),
                byte_pos: 0,
                offset_span: 1,
                timestamp_ms: 1000,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"epoch1-write")),
        ))
        .await;
    assert!(
        wm1.is_some(),
        "epoch 1 Forward must succeed after epoch 0 seal"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_seal_on_existing_secondary_fences_successor_init_and_forward() {
    // Regression test for ISSUE-001 (existing Secondary successor path):
    // After sealing an existing Secondary at epoch 3, a delayed same-epoch
    // successor ForwardInitExtent and Forward must be rejected; epoch 4 succeeds.
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(402);

    let reg3 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(10), Epoch(3), Offset(0), 4096);
    assert!(!reg3.is_error_response());
    let wm0 = store
        .handle_forward(Frame::new(
            VariableHeader::Forward {
                stream_id,
                extent_id: ExtentId(10),
                epoch: Epoch(3),
                offset: Offset(0),
                byte_pos: 0,
                offset_span: 1,
                timestamp_ms: 1000,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"ok")),
        ))
        .await;
    assert!(wm0.is_some());

    // Seal epoch 3 on this Secondary.
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 10,
                    stream_id,
                    epoch: Epoch(3),
                    extent_id_from: ExtentId(10),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();

    // Delayed same-epoch successor ForwardInitExtent(extent 11, epoch 3) must be ignored.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id: ExtentId(11),
                epoch: Epoch(3),
                start_offset: Offset(1),
                extent_capacity: 4096,
                cache_extents: 4,
                min_extent_capacity: 4096,
                max_extent_capacity: 8192,
                extent_growth_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ))
        .await;
    assert!(
        store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .with_extent(ExtentId(11), |_| ())
            .is_none(),
        "sealed epoch 3 must reject successor ForwardInitExtent"
    );

    // Further Forward for sealed epoch 3 must return no Watermark.
    let wm_stale = store
        .handle_forward(Frame::new(
            VariableHeader::Forward {
                stream_id,
                extent_id: ExtentId(10),
                epoch: Epoch(3),
                offset: Offset(1),
                byte_pos: 14,
                offset_span: 1,
                timestamp_ms: 1001,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"late")),
        ))
        .await;
    assert!(wm_stale.is_none());

    // Epoch 4 registered eagerly via SM succeeds.
    let reg4 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(12), Epoch(4), Offset(1), 4096);
    assert!(!reg4.is_error_response());
    let wm4 = store
        .handle_forward(Frame::new(
            VariableHeader::Forward {
                stream_id,
                extent_id: ExtentId(12),
                epoch: Epoch(4),
                offset: Offset(1),
                byte_pos: 0,
                offset_span: 1,
                timestamp_ms: 1000,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"new-epoch")),
        ))
        .await;
    assert!(wm4.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arena_budget_enforced_atomically_across_primary_secondary_and_standby() {
    // Regression test for ISSUE-004:
    // Budget fits exactly 2 x 4096B extents (8192B).
    // 1. Primary stream with enable_extent_pool=true uses 4096B active + 4096B standby = 8192B,
    //    or if budget is 4096B, standby prealloc must NOT overshoot 4096B.
    // 2. Concurrent Secondary ForwardInitExtent exceeding budget must be rejected & quarantined
    //    without ever exceeding max_memory_bytes.
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(8192);
    let store = Arc::new(store);

    // Register Primary stream 500 with 4096B capacity and enable_extent_pool=true.
    let mut cfg = test_config(500, 1);
    cfg.policy.min_capacity = 4096;
    cfg.policy.max_capacity = 4096;
    cfg.policy.cache = 2;
    cfg.policy.enable_extent_pool = true;
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!resp.is_error_response());
    // Wait briefly for standby prealloc to complete (4096 active + 4096 standby = 8192 == budget).
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        store.allocated_arena_bytes() <= 8192,
        "reserved bytes {} exceeded budget 8192",
        store.allocated_arena_bytes()
    );

    // Concurrent Secondary ForwardInitExtent across 8 streams of 4096B each must NEVER exceed 8192B!
    let mut handles = Vec::new();
    for i in 501..=508u32 {
        let s = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            s.handle_forward_init_extent(Frame::new(
                VariableHeader::ForwardInitExtent {
                    stream_id: StreamId(i),
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: Offset(0),
                    extent_capacity: 4096,
                    cache_extents: 2,
                    min_extent_capacity: 4096,
                    max_extent_capacity: 4096,
                    extent_growth_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    enable_extent_pool: true,
                },
                None,
            ))
            .await;
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        store.allocated_arena_bytes() <= 8192,
        "concurrent Secondary ForwardInitExtent + standby exceeded 8192B budget: {}",
        store.allocated_arena_bytes()
    );
    // At least one rejected Secondary must have been quarantined.
    assert!(
        (501..=508u32).any(|i| store.forwarding_quarantined(StreamId(i), Epoch(0))),
        "budget-rejected Secondary ForwardInitExtent must quarantine the stream epoch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_budget_active_plus_standby_rollover_and_recycle_register() {
    // Regression test for OPEN-001:
    // 1. Memory stream with fixed 4096B capacity, cache=2, enable_extent_pool=true,
    //    and exact node budget = 8192B (fits active 4096B + standby 4096B).
    // 2. Appending through multiple ExtentFull rollovers MUST reuse the standby
    //    and recycled evicted arenas without stalling or exceeding 8192B.
    // 3. RegisterExtent at a new epoch on the full-budget stream MUST recycle
    //    an eligible cached arena rather than failing on a pre-eviction precheck.
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(8192);
    let store = Arc::new(store);

    let stream_id = StreamId(600);
    let cfg = StreamConfig {
        stream_id,
        replication_factor: 1,
        epoch: Epoch(0),
        storage_class: StorageClass::Memory,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        policy: ExtentPolicy {
            cache: 2,
            min_capacity: 4096,
            max_capacity: 4096,
            scale_factor: 1,
            enable_extent_pool: true,
        },
    };
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!resp.is_error_response());

    // Wait for standby prealloc to fill the exact 8192B budget (4096 active + 4096 standby).
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(store.allocated_arena_bytes(), 8192);

    // Append 12 x 1024B records -> triggers multiple full rollovers at exact 8192B budget.
    let payload = Bytes::from(vec![b'Z'; 1024]);
    for i in 0..12u64 {
        let r = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i as u32,
                        stream_id,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(payload.clone()),
                ),
                None,
            )
            .await
            .unwrap();
        assert!(
            !r.is_error_response(),
            "append {i} failed under exact active+standby budget: {}",
            r.error_message()
        );
        assert!(
            store.allocated_arena_bytes() <= 8192,
            "budget exceeded during rollover at append {i}: {}",
            store.allocated_arena_bytes()
        );
    }

    // Verify rollover actually occurred (multiple extents created).
    {
        let streams = store.streams.pin();
        let s = streams.get(&stream_id).unwrap();
        assert!(
            s.mutable_extent_id().unwrap().0 >= 3,
            "expected >= 3 extents after 12 KiB of appends on 4 KiB arenas"
        );
    }

    // Seal epoch 0 and register epoch 1 at exact 8192B budget: must succeed by
    // recycling an eligible cached/pooled arena without exceeding 8192B!
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 99,
                    stream_id,
                    extent_id_from: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();

    let mut cfg1 = cfg;
    cfg1.epoch = Epoch(1);
    let reg1 = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 100,
                    extent_id: ExtentId(10),
                    role: 0,
                    start_offset: Offset(12),
                    config: cfg1,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        !reg1.is_error_response(),
        "RegisterExtent at full budget must recycle eligible cached arena, got: {}",
        reg1.error_message()
    );
    assert!(
        store.allocated_arena_bytes() <= 8192,
        "reserved bytes {} exceeded budget 8192 after RegisterExtent recycle",
        store.allocated_arena_bytes()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_prepare_rejects_absent_stream_and_succeeds_for_registered_replicas() {
    // Pillar 2 invariant:
    // - Absent (restarted/uninitialized) EN fails closed with UnknownStream error
    //   and still fences `epoch` in `sealed_epochs`.
    // - Eagerly registered Primary (role=0) and Secondary (role=1) both succeed
    //   on SealExtentNodePrepare (and on idempotent retry).
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(701);

    // 1. Absent stream (restarted EN) -> SealExtentNodeRespError(UnknownStream).
    let absent_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 1,
                    stream_id,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        absent_resp.is_error_response(),
        "absent/restarted EN must return error instead of fabricating Ok(start_offset)"
    );
    assert_eq!(absent_resp.error_code(), ErrorCode::UnknownStream as u16);
    assert!(
        store.is_epoch_sealed(stream_id, Epoch(0)),
        "absent/restarted EN must still fence epoch 0"
    );

    // 2. Registered Primary -> Ok(SealExtentNodeResp) (initial & retry).
    let primary_sid = StreamId(702);
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(primary_sid.0, 1),
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!reg.is_error_response());

    for req_id in [3u32, 4u32] {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: req_id,
                        stream_id: primary_sid,
                        epoch: Epoch(0),
                        extent_id_from: ExtentId(1),
                        start_offset: 0,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                resp.variable_header,
                VariableHeader::SealExtentNodeResp { .. }
            ),
            "live Primary must return SealExtentNodeResp (req_id={req_id}), got {resp:?}"
        );
    }

    // 3. Eagerly registered Secondary (role=1) -> Ok(SealExtentNodeResp).
    let sec_sid = StreamId(703);
    let sec_reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 5,
                    extent_id: ExtentId(1),
                    role: 1,
                    start_offset: Offset(0),
                    config: test_config(sec_sid.0, 2),
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!sec_reg.is_error_response());
    let sec_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 6,
                    stream_id: sec_sid,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            sec_resp.variable_header,
            VariableHeader::SealExtentNodeResp { .. }
        ),
        "eagerly registered Secondary must return SealExtentNodeResp, got {sec_resp:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capacity_bounds_reject_zero_and_oversized_without_ub() {
    // Regression test for blocking.md #7:
    // 1. ForwardInitExtent with extent_capacity=0 or 3 must be rejected & quarantined
    //    without invoking alloc on a zero-sized Layout (UB).
    // 2. RegisterExtent with min_capacity < 4 or max_capacity > 256 MiB must return error.
    let store = ExtentNodeStore::new();

    for (sid, bad_cap) in [
        (StreamId(710), 0u32),
        (StreamId(711), 3u32),
        (StreamId(712), 512 * 1024 * 1024),
    ] {
        store
            .handle_forward_init_extent(Frame::new(
                VariableHeader::ForwardInitExtent {
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: Offset(0),
                    extent_capacity: bad_cap,
                    cache_extents: 4,
                    min_extent_capacity: 4096,
                    max_extent_capacity: 4096,
                    extent_growth_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    enable_extent_pool: false,
                },
                None,
            ))
            .await;
        assert!(
            store.forwarding_quarantined(sid, Epoch(0)),
            "invalid extent_capacity={bad_cap} must quarantine stream {sid}"
        );
        assert!(
            store.streams.pin().get(&sid).is_none(),
            "invalid extent_capacity={bad_cap} must not create stream {sid}"
        );
    }

    // RegisterExtent with min_capacity = 2 (< MIN_EXTENT_CAPACITY_FLOOR = 4) -> rejected.
    let mut cfg_small = test_config(713, 1);
    cfg_small.policy.min_capacity = 2;
    cfg_small.policy.max_capacity = 4096;
    let r_small = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg_small,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        r_small.is_error_response(),
        "min_capacity=2 must be rejected"
    );

    // RegisterExtent with max_capacity > 256 MiB -> rejected.
    let mut cfg_huge = test_config(714, 1);
    cfg_huge.policy.min_capacity = 4096;
    cfg_huge.policy.max_capacity = 512 * 1024 * 1024;
    let r_huge = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg_huge,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        r_huge.is_error_response(),
        "max_capacity=512MiB must be rejected"
    );
}
