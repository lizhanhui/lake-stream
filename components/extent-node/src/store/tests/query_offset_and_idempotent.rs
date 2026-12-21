use super::*;

/// R2-2 regression: shutdown flush promotion still recovers an older RF=1 epoch after a newer `RegisterExtent` arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_promotion_recovers_older_rf1_epoch_after_newer_register_extent() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, _flush_rx) = tokio::sync::mpsc::channel(8);
    let (update_tx, _update_rx) = tokio::sync::mpsc::channel(8);
    store.set_flush_tx(flush_tx);
    store.set_update_tx(update_tx);

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    let sid = StreamId(9102);

    // 1. Register standalone RF=1 Epoch(1) and append 4 records.
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: StreamConfig {
                        stream_id: sid,
                        replication_factor: 1,
                        epoch: Epoch(1),
                        storage_class: StorageClass::S3,
                        timestamp_type: common::types::TimestampType::LogAppendTime,
                        policy: ExtentPolicy::default(),
                    },
                    replica_addrs: vec![],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            Some(&resp_tx),
        )
        .await;
    for i in 0..4u32 {
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("e1-{i}"))),
                ),
                Some(&resp_tx),
            )
            .await;
    }

    // 2. Phase 1 Prepare seals Epoch(1) WITHOUT delivering Phase 2 Commit.
    let prep = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 20,
                    stream_id: sid,
                    epoch: Epoch(1),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            Some(&resp_tx),
        )
        .await
        .expect("prepare response");
    assert!(!prep.is_error_response());

    // 3. Register Epoch(2) on the SAME node (replacing stream.epoch() and ReplicaInfo!).
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 21,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(4),
                    config: StreamConfig {
                        stream_id: sid,
                        replication_factor: 1,
                        epoch: Epoch(2),
                        storage_class: StorageClass::S3,
                        timestamp_type: common::types::TimestampType::LogAppendTime,
                        policy: ExtentPolicy::default(),
                    },
                    replica_addrs: vec![],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            Some(&resp_tx),
        )
        .await;

    // 4. R2-2: shutdown promotion MUST still discover and promote older Epoch(1)
    //    WITHOUT falsely setting FLAG_SM_SEAL_ACKED locally (R2-3).
    let updates = store.promote_standalone_pending_seal_flushes_for_shutdown();
    assert_eq!(updates.len(), 1);
    match &updates[0] {
        ExtentUpdate::Sealed {
            stream_id,
            sealed_extent_id,
            start_offset,
            end_offset,
            epoch,
            ..
        } => {
            assert_eq!(*stream_id, sid);
            assert_eq!(*sealed_extent_id, ExtentId(1));
            assert_eq!(*start_offset, 0);
            assert_eq!(*end_offset, 4);
            assert_eq!(*epoch, Epoch(1));
        }
        other => panic!("expected Sealed update for Epoch(1), got {other:?}"),
    }

    // Verify extent 1 is flush-authorized but NOT falsely marked SM_SEAL_ACKED.
    let guard = store.streams.pin();
    let stream = guard.get(&sid).unwrap();
    let (auth, acked) = stream
        .with_extent(ExtentId(1), |e| {
            (e.is_flush_authorized(), e.is_sm_seal_acked())
        })
        .unwrap();
    assert!(auth, "extent 1 must be flush-authorized after promotion");
    assert!(
        !acked,
        "R2-3: shutdown promotion must not falsely mark FLAG_SM_SEAL_ACKED before SM ACKs"
    );
}

/// R2-3 & R2-4 regression: shutdown awaits backpressure on tiny update/flush queues instead of dropping notifications.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_delivers_updates_and_flushes_with_backpressure_on_tiny_queues() {
    let mut store = ExtentNodeStore::new();
    // Deliberately tiny capacity-1 channels to prove awaited backpressure never drops!
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(1);
    let (update_tx, mut update_rx) = tokio::sync::mpsc::channel(1);
    store.set_flush_tx(flush_tx);
    store.set_update_tx(update_tx);

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(32);

    // Create 4 standalone RF=1 S3 streams with data and prepare them (no Phase 2 Commit).
    for s in 1..=4u32 {
        let sid = StreamId(9200 + s);
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::RegisterExtent {
                        request_id: s * 10,
                        extent_id: ExtentId(1),
                        role: 0,
                        start_offset: Offset(0),
                        config: StreamConfig {
                            stream_id: sid,
                            replication_factor: 1,
                            epoch: Epoch(1),
                            storage_class: StorageClass::S3,
                            timestamp_type: common::types::TimestampType::LogAppendTime,
                            policy: ExtentPolicy::default(),
                        },
                        replica_addrs: vec![],
                        timestamp_floor_ms: 0,
                        trim_offset: 0,
                        producer_state: None,
                    },
                    None,
                ),
                Some(&resp_tx),
            )
            .await;
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: s * 10 + 1,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("payload-{s}"))),
                ),
                Some(&resp_tx),
            )
            .await;
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: s * 10 + 2,
                        stream_id: sid,
                        epoch: Epoch(1),
                        extent_id_from: ExtentId(1),
                        start_offset: 0,
                    },
                    None,
                ),
                Some(&resp_tx),
            )
            .await;
    }

    let updates = store.promote_standalone_pending_seal_flushes_for_shutdown();
    assert_eq!(updates.len(), 4);

    // Consumer drains update_rx slowly so capacity-1 update_tx exercises backpressure (R2-3).
    let update_consumer = tokio::spawn(async move {
        let mut received = 0usize;
        while update_rx.recv().await.is_some() {
            received += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
            if received == 4 {
                break;
            }
        }
        received
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    assert!(
        store
            .deliver_shutdown_sealed_updates(updates, deadline)
            .await
    );
    assert_eq!(update_consumer.await.unwrap(), 4);

    // Consumer drains flush_rx slowly so capacity-1 flush_tx exercises backpressure (R2-4).
    let flush_consumer = tokio::spawn(async move {
        let mut received = 0usize;
        while flush_rx.recv().await.is_some() {
            received += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
            if received == 4 {
                break;
            }
        }
        received
    });

    let enqueued = store
        .enqueue_all_authorized_flushes_for_shutdown(
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await;
    assert_eq!(enqueued, 4);
    assert_eq!(flush_consumer.await.unwrap(), 4);
}

/// CRB-003 regression: `AppendBatch` rejects an oversized entry atomically without partial commit or extent rollover.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_batch_rejects_oversized_entry_without_partial_commit_or_rollover() {
    use crate::extent::encode_entry_header;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(303);
    let epoch = Epoch(1);
    let max_cap = 64u32;

    // Register stream with tight max_extent_capacity = 64 bytes.
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: max_cap,
                    max_capacity: max_cap,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec![],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let reg_resp = store.handle_frame(reg, None).await.unwrap();
    assert!(!reg_resp.is_error_response());

    // Build a 2-entry AppendBatch: entry 0 fits (16 + 4 = 20B <= 64B), entry 1 exceeds 64B (16 + 60 = 76B > 64B).
    let mut raw = Vec::new();
    raw.extend_from_slice(&encode_entry_header(4, 1000, 1));
    raw.extend_from_slice(b"good");
    raw.extend_from_slice(&encode_entry_header(60, 2000, 1));
    raw.extend_from_slice(&[b'x'; 60]);

    let batch_req = Frame::new(
        VariableHeader::AppendBatch {
            request_id: 2,
            stream_id,
            epoch,
            entry_count: 2,
            sequences: Vec::new(),
        },
        Some(Bytes::from(raw)),
    );
    let (resp_tx, mut resp_rx) = tokio::sync::mpsc::channel(4);
    let immediate = store.handle_frame(batch_req, Some(&resp_tx)).await;
    let resp = match immediate {
        Some(f) => f,
        None => tokio::time::timeout(Duration::from_secs(2), resp_rx.recv())
            .await
            .expect("oversized AppendBatch must return promptly")
            .unwrap(),
    };
    assert!(
        resp.is_error_response(),
        "oversized AppendBatch must return AppendAckError, got {:?}",
        resp.variable_header
    );

    // Verify atomic rejection: entry 0 was NOT partially committed and ExtentId(1) did NOT roll over!
    let streams = store.streams.pin();
    let stream = streams.get(&stream_id).unwrap();
    assert_eq!(stream.mutable_extent_id(), Some(ExtentId(1)));
    assert_eq!(stream.max_offset(), Offset(0));
}

/// Regression test for `KB-001`: On an RF=2 Primary, local appends must remain invisible to
/// `Read` and `QueryOffset` (returning `high_watermark = 0` and 0 entries) until a Secondary
/// `Watermark` advances the quorum-committed frontier in `AckQueue`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rf2_primary_read_and_query_offset_hide_unquorumed_appends_until_watermark() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(777);
    let epoch = Epoch(1);

    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec!["127.0.0.1:19999".to_string()],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let reg_resp = store.handle_frame(reg, None).await.unwrap();
    assert!(!reg_resp.is_error_response());

    // Append 1 entry spanning 3 logical offsets (offsets 0..3). Without a downstream Secondary
    // Watermark, the record sits in Primary's local arena (`max_offset() == 3`), NOT quorum-acked!
    let (resp_tx, mut resp_rx) = tokio::sync::mpsc::channel(4);
    let append = Frame::new(
        VariableHeader::Append {
            request_id: 2,
            stream_id,
            epoch,
            offset_span: 3,
            timestamp_ms: 12345,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"unquorumed-batch")),
    );
    let immediate = store.handle_frame(append, Some(&resp_tx)).await;
    assert!(
        immediate.is_none(),
        "RF=2 append must defer ACK until quorum"
    );

    // No pool is installed: bypassing an empty reservation must not bypass RF=2 quorum.
    assert!(resp_rx.try_recv().is_err());
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert!(!stream.view().has_secondaries());
        assert!(stream.ack_queue().unwrap().has_pending_acks(epoch));
        assert_eq!(stream.max_offset(), Offset(3));
        assert_eq!(stream.quorum_committed_offset(epoch, false), Offset(0));
    }

    // QueryOffset must return 0 (quorum HWM), NOT 3!
    let qo = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 3,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(qo.offset(), Offset(0));

    // Read(offset=0) must return 0 entries and high_watermark=0!
    let rd_before = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 4,
                    stream_id,
                    extent_id: ExtentId(1),
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 64 * 1024,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    match rd_before.variable_header {
        VariableHeader::ReadResp {
            entry_count,
            high_watermark,
            ..
        } => {
            assert_eq!(entry_count, 0, "unquorumed append must NOT be readable");
            assert_eq!(high_watermark, Offset(0));
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }

    // Simulate Secondary Watermark(offset=2) confirming offsets 0..=2 (exclusive end = 3).
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let aq = stream.ack_queue().expect("AckQueue initialized");
        let _ = aq.update_watermark(epoch, ExtentId(1), 0, 2);
    }
    let ack = resp_rx
        .try_recv()
        .expect("AppendAck delivered after quorum");
    assert!(!ack.is_error_response());

    // Now QueryOffset == 3 and Read(0) returns the entry with high_watermark == 3!
    let qo_after = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 5,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(qo_after.offset(), Offset(3));

    let rd_after = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 6,
                    stream_id,
                    extent_id: ExtentId(1),
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 64 * 1024,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    match rd_after.variable_header {
        VariableHeader::ReadResp {
            entry_count,
            high_watermark,
            ..
        } => {
            assert_eq!(entry_count, 1);
            assert_eq!(high_watermark, Offset(3));
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }

    // DeleteStream fails closed if S3 keys are requested on an EN without S3 configured (`KB2-003`).
    let del_s3_fail = store
        .handle_frame(
            Frame::new(
                VariableHeader::DeleteStream {
                    request_id: 7,
                    stream_id,
                    s3_keys: vec![format!("default/data/{}/0_3.dat", stream_id.0)],
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        del_s3_fail.is_error_response(),
        "DeleteStream must fail closed when S3 keys cannot be deleted"
    );
    assert!(store.streams.pin().get(&stream_id).is_some());

    // DeleteStream with empty S3 keys evicts in-memory stream and replica state immediately (`KB-004`).
    let del_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::DeleteStream {
                    request_id: 8,
                    stream_id,
                    s3_keys: Vec::new(),
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!del_resp.is_error_response());
    assert!(store.streams.pin().get(&stream_id).is_none());
    assert!(store.get_replica_info(stream_id).is_none());
}

/// Regression test for `KBC-002`: `QueryOffset { require_active_primary: true }` returns
/// `NotPrimary` on both a Secondary replica and a sealed former Primary, and `ReadResp` reports
/// `is_active_primary = false` once an extent is sealed so brokers invalidate stale caches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_offset_require_active_primary_rejects_secondary_and_sealed_primary() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(778);

    // 1. Register as Secondary (role = ROLE_SECONDARY) at epoch 1.
    let reg_sec = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_SECONDARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec![],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    assert!(
        !store
            .handle_frame(reg_sec, None)
            .await
            .unwrap()
            .is_error_response()
    );

    // Strict primary QueryOffset on a Secondary MUST fail with NotPrimary!
    let qo_sec = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 2,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(qo_sec.is_error_response());
    assert_eq!(qo_sec.error_code(), ErrorCode::NotPrimary as u16);

    // 2. Promote to Primary at epoch 2, then seal epoch 2 -> must return NotPrimary & is_active_primary=false!
    let reg_pri = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 3,
            extent_id: ExtentId(2),
            role: common::types::ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(2),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec![],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    assert!(
        !store
            .handle_frame(reg_pri, None)
            .await
            .unwrap()
            .is_error_response()
    );

    // Seal epoch 2 via SealExtentNodePrepare.
    let seal = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 4,
            stream_id,
            epoch: Epoch(2),
            extent_id_from: ExtentId(2),
            start_offset: 0,
        },
        None,
    );
    assert!(
        !store
            .handle_frame(seal, None)
            .await
            .unwrap()
            .is_error_response()
    );

    let qo_sealed = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 5,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(qo_sealed.is_error_response());
    assert_eq!(qo_sealed.error_code(), ErrorCode::NotPrimary as u16);

    let rd_sealed = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 6,
                    stream_id,
                    extent_id: ExtentId(2),
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 64 * 1024,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    match rd_sealed.variable_header {
        VariableHeader::ReadResp {
            extent_sealed,
            is_active_primary,
            ..
        } => {
            assert!(extent_sealed);
            assert!(!is_active_primary);
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }
}
