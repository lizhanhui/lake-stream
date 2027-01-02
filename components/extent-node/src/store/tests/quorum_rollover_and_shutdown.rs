use super::*;

/// CARBON-003 regression: a TTL-evicted Secondary handles resumed rollover and higher-extent sealing cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ttl_evicted_secondary_handles_resumed_rollover_and_higher_extent_seal() {
    use std::time::Duration;

    let mut store = ExtentNodeStore::new();
    store.set_flushed_cache_ttl(Duration::from_millis(1));
    let store = Arc::new(store);
    let stream_id = StreamId(734);

    // Register Secondary at Epoch(0), ExtentId(1), Offset(0).
    let reg =
        register_secondary_extent_sync(&store, stream_id, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    // Roll across 1,050 flushed extents (> MAX_EVICTED_EXTENT_META = 1024) on Secondary,
    // then TTL-evict ALL of them so `stream.extents` is completely empty!
    for eid in 1..=1050u32 {
        let off = (eid - 1) as u64;
        if eid > 1 {
            store
                .handle_forward_init_extent(Frame::new(
                    VariableHeader::ForwardInitExtent {
                        stream_id,
                        extent_id: ExtentId(eid),
                        epoch: Epoch(0),
                        start_offset: Offset(off),
                        extent_capacity: 4096,
                        cache_extents: 4,
                        min_extent_capacity: 4096,
                        max_extent_capacity: 4096,
                        extent_growth_factor: 1,
                        storage_class: StorageClass::S3,
                        timestamp_type: common::types::TimestampType::LogAppendTime,
                        enable_extent_pool: false,
                    },
                    None,
                ))
                .await;
        }
        let wm = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id,
                        extent_id: ExtentId(eid),
                        epoch: Epoch(0),
                        offset: Offset(off),
                        byte_pos: 0,
                        offset_span: 1,
                        timestamp_ms: 1000,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"x")),
                ),
                None,
            )
            .await;
        assert!(wm.is_some(), "forward on extent {eid} should succeed");

        // Seal locally via ForwardChecksum and mark flushed via ForwardFlushed.
        let crc = {
            let g = store.streams.pin();
            let s = g.get(&stream_id).unwrap();
            s.with_extent(ExtentId(eid), |e| {
                crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &e.committed_data()) as u32
            })
            .unwrap()
        };
        store
            .handle_forward_checksum(Frame::new(
                VariableHeader::ForwardChecksum {
                    stream_id,
                    extent_id: ExtentId(eid),
                    epoch: Epoch(0),
                    checksum: crc,
                    committed_bytes: 5,
                },
                None,
            ))
            .await;
        store
            .handle_forward_flushed(Frame::new(
                VariableHeader::ForwardFlushed {
                    request_id: eid,
                    stream_id,
                    extent_id: ExtentId(eid),
                    epoch: Epoch(0),
                },
                None,
            ))
            .await;
    }

    tokio::time::sleep(Duration::from_millis(5)).await;
    let evicted_count = store.evict_expired_flushed_extents().await;
    assert!(evicted_count > 0);
    {
        let g = store.streams.pin();
        let s = g.get(&stream_id).unwrap();
        assert_eq!(
            s.mutable_extent_id(),
            None,
            "all extents must be TTL-evicted"
        );
        assert_eq!(
            s.max_offset(),
            Offset(1050),
            "max_offset must preserve evicted end_offset=1050 instead of regressing to 0"
        );
    }

    // 1. Sub-case A: If Primary resumes writing on ExtentId(1051) after idle TTL eviction,
    //    ForwardInitExtent(1051, start_offset=1050) must NOT falsely quarantine Secondary!
    let store_resume = ExtentNodeStore::new();
    let sid_resume = StreamId(735);
    let _ = register_secondary_extent_sync(
        &store_resume,
        sid_resume,
        ExtentId(1),
        Epoch(0),
        Offset(0),
        4096,
    );
    store_resume
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id: sid_resume,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    offset: Offset(0),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"idle-0")),
            ),
            None,
        )
        .await;
    {
        let g = store_resume.streams.pin();
        let s = g.get(&sid_resume).unwrap();
        s.seal(ExtentId(1), Some(1));
        s.mark_extent_flushed(ExtentId(1), Some(Epoch(0)));
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    {
        let g = store_resume.streams.pin();
        let s = g.get(&sid_resume).unwrap();
        assert_eq!(s.evict_expired_flushed_extents(Duration::from_millis(1)), 1);
        assert_eq!(s.mutable_extent_id(), None);
    }
    store_resume
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id: sid_resume,
                extent_id: ExtentId(2),
                epoch: Epoch(0),
                start_offset: Offset(1),
                extent_capacity: 4096,
                cache_extents: 4,
                min_extent_capacity: 4096,
                max_extent_capacity: 4096,
                extent_growth_factor: 1,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ))
        .await;
    assert!(
        !store_resume.forwarding_quarantined(sid_resume, Epoch(0)),
        "resumed ForwardInitExtent after TTL eviction must not quarantine Secondary"
    );
    let wm_resumed = store_resume
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id: sid_resume,
                    extent_id: ExtentId(2),
                    epoch: Epoch(0),
                    offset: Offset(1),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"resumed-1")),
            ),
            None,
        )
        .await;
    assert!(wm_resumed.is_some());

    // 2. Sub-case B: Primary opened ExtentId(1051) via TimeBasedFlush (recorded in SM as
    //    active extent_id_from=1051) and then died. Secondary (with 0 in-memory extents
    //    and >1024 evicted extents) MUST answer SealExtentNodePrepare(Epoch(0), 1051) with
    //    (ExtentId(1050), 1049, 1050)!
    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 77,
                    stream_id,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1051),
                    start_offset: 1050,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        !seal_resp.is_error_response(),
        "TTL-evicted Secondary must succeed on SealExtentNodePrepare for higher extent_id_from: {seal_resp:?}"
    );
    match seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp {
            extent_id,
            start_offset,
            end_offset,
            ..
        } => {
            assert_eq!(extent_id, ExtentId(1050));
            assert_eq!(start_offset, 1049);
            assert_eq!(end_offset, 1050);
        }
        other => panic!("expected SealExtentNodeResp, got {other:?}"),
    }

    // Epoch isolation: querying an unregistered Epoch(1) must STILL fail closed with UnknownStream!
    let wrong_epoch_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 78,
                    stream_id,
                    epoch: Epoch(1),
                    extent_id_from: ExtentId(1051),
                    start_offset: 1050,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(wrong_epoch_resp.is_error_response());
    assert_eq!(
        wrong_epoch_resp.error_code(),
        ErrorCode::UnknownStream as u16
    );
}

/// CARBON-004 regression: shutdown seals only non-empty standalone S3 active extents for durability.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_seals_only_non_empty_standalone_s3_active_extents() {
    let mut store = ExtentNodeStore::new();
    let (update_tx, mut update_rx) = tokio::sync::mpsc::channel(16);
    let (flush_tx, _flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_update_tx(update_tx);
    store.set_flush_tx(flush_tx);

    let s_rf1_s3 = StreamId(740);
    let s_rf1_empty = StreamId(741);
    let s_rf1_mem = StreamId(742);
    let s_rf2_s3 = StreamId(743);

    for (sid, rf, sc, addrs) in [
        (s_rf1_s3, 1u8, StorageClass::S3, Vec::new()),
        (s_rf1_empty, 1u8, StorageClass::S3, Vec::new()),
        (s_rf1_mem, 1u8, StorageClass::Memory, Vec::new()),
        (
            s_rf2_s3,
            2u8,
            StorageClass::S3,
            vec!["127.0.0.1:19992".to_string()],
        ),
    ] {
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: sid.0,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: sid,
                    replication_factor: rf,
                    epoch: Epoch(0),
                    storage_class: sc,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 4,
                        min_capacity: 4096,
                        max_capacity: 4096,
                        scale_factor: 1,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: addrs,
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        );
        assert!(
            !store
                .handle_frame(reg, None)
                .await
                .unwrap()
                .is_error_response()
        );
    }

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    // Append 3 records to s_rf1_s3, 1 to s_rf1_mem, 1 to s_rf2_s3; leave s_rf1_empty at 0.
    for i in 0..3u32 {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 100 + i,
                        stream_id: s_rf1_s3,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("s3-rf1-{i}"))),
                ),
                Some(&resp_tx),
            )
            .await;
    }
    for sid in [s_rf1_mem, s_rf2_s3] {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 200 + sid.0,
                        stream_id: sid,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"other")),
                ),
                Some(&resp_tx),
            )
            .await;
    }

    let sealed_count = store.seal_standalone_s3_active_extents_for_shutdown().await;
    assert_eq!(
        sealed_count, 1,
        "only non-empty standalone RF=1 S3 active extent must be sealed on shutdown"
    );

    let upd = update_rx
        .try_recv()
        .expect("shutdown seal must emit ExtentUpdate::Sealed");
    match upd {
        ExtentUpdate::Sealed {
            stream_id,
            sealed_extent_id,
            start_offset,
            end_offset,
            new_extent_id,
            epoch,
            ..
        } => {
            assert_eq!(stream_id, s_rf1_s3);
            assert_eq!(sealed_extent_id, ExtentId(1));
            assert_eq!(start_offset, 0);
            assert_eq!(end_offset, 3);
            assert_eq!(new_extent_id, ExtentId(0));
            assert_eq!(epoch, Epoch(0));
        }
        other => panic!("expected ExtentUpdate::Sealed, got {other:?}"),
    }
    assert!(update_rx.try_recv().is_err());

    let guard = store.streams.pin();
    assert!(!guard.get(&s_rf1_s3).unwrap().is_mutable());
    assert!(guard.get(&s_rf1_empty).unwrap().is_mutable());
    assert!(guard.get(&s_rf1_mem).unwrap().is_mutable());
    assert!(guard.get(&s_rf2_s3).unwrap().is_mutable());
}

/// CARBON-005 regression: `SealExtentNodeCommit` surfaces full `flush_tx` backpressure and recovers via retry and reconciler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_commit_fails_on_full_flush_tx_and_recovers_via_retry_and_reconciler() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(1);
    store.set_flush_tx(flush_tx.clone());

    let s_reconcile = StreamId(745);
    let s_retry = StreamId(746);

    for sid in [s_reconcile, s_retry] {
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: sid.0,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: sid,
                    replication_factor: 1,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 4,
                        min_capacity: 4096,
                        max_capacity: 4096,
                        scale_factor: 1,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        );
        assert!(
            !store
                .handle_frame(reg, None)
                .await
                .unwrap()
                .is_error_response()
        );
        for i in 0..3u32 {
            let r = store
                .handle_frame(
                    Frame::new(
                        VariableHeader::Append {
                            request_id: 100 + i,
                            stream_id: sid,
                            epoch: Epoch(0),
                            offset_span: 1,
                            timestamp_ms: 0,
                            sequence: common::types::EntrySequence::NONE,
                        },
                        Some(Bytes::from(format!("rec-{i}"))),
                    ),
                    None,
                )
                .await
                .unwrap();
            assert!(!r.is_error_response());
        }
        let prep = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: 200 + sid.0,
                        stream_id: sid,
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
        assert!(!prep.is_error_response());
    }

    // Saturate the 1-slot flush_tx channel before Phase 2 SealExtentNodeCommit arrives.
    flush_tx
        .try_send(crate::s3_flusher::FlushRequest {
            stream_id: StreamId(999),
            extent_id: ExtentId(999),
            start_offset: 0,
            end_offset: 1,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .unwrap();

    // 1. Both SealExtentNodeCommit calls MUST return error responses when flush_tx is full
    //    so SM retains commit_pending=1!
    for sid in [s_reconcile, s_retry] {
        let commit_err = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodeCommit {
                        request_id: 300 + sid.0,
                        stream_id: sid,
                        extent_id: ExtentId(1),
                        epoch: Epoch(0),
                        start_offset: 0,
                        end_offset: 3,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert!(
            commit_err.is_error_response(),
            "SealExtentNodeCommit must error on saturated flush_tx so SM retries: {commit_err:?}"
        );
    }

    // Even if `s_reconcile` is subsequently demoted to Secondary at Epoch(1):
    let demote =
        register_secondary_extent_sync(&store, s_reconcile, ExtentId(2), Epoch(1), Offset(3), 4096);
    assert!(!demote.is_error_response());

    // Drain blocker -> retry SealExtentNodeCommit on `s_retry` succeeds!
    assert_eq!(flush_rx.try_recv().unwrap().stream_id, StreamId(999));
    let commit_ok = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 400,
                    stream_id: s_retry,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 3,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit_ok.is_error_response());
    let req_retry = flush_rx
        .try_recv()
        .expect("retried SealExtentNodeCommit must enqueue FlushRequest");
    assert_eq!(req_retry.stream_id, s_retry);
    assert_eq!(req_retry.end_offset, 3);

    // And `reconcile_unflushed_extents()` recovers `s_reconcile`'s Epoch(0) extent even
    // though Epoch(0) is sealed and this node is now a Secondary at Epoch(1)!
    store.reconcile_unflushed_extents();
    let req_reconciled = flush_rx
        .try_recv()
        .expect("reconcile_unflushed_extents must recover flush-authorized sealed-epoch extent");
    assert_eq!(req_reconciled.stream_id, s_reconcile);
    assert_eq!(req_reconciled.extent_id, ExtentId(1));
    assert_eq!(req_reconciled.end_offset, 3);
    assert_eq!(req_reconciled.epoch, Epoch(0));
}
