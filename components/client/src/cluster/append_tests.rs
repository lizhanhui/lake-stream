use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, ExtentInfo, ExtentState, Offset, ReplicaDetail,
    StreamId, TimestampType,
};
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::codec::{FramedRead, FramedWrite};

use crate::{AppendEntryInput, ClusterClient};

/// All three append paths (`append_entry`, `append_batch`, and
/// `append_entries_with_writer_token`) must recover from `ReplicationTimeout`:
/// - When SM already advanced the epoch (e.g. via `HealReplica` on `QuorumTimeout`),
///   pick up the healed route via `DescribeStream` without a redundant seal.
/// - When SM has not yet advanced the epoch, seal via `SealStreamManagerRequest`
///   and retry on the new epoch, preserving `writer_token`, `EntrySequence`, and
///   `on_enqueued`.
#[tokio::test]
async fn append_paths_recover_from_replication_timeout_via_refresh_or_seal() {
    for sm_pre_healed in [true, false] {
        for path_kind in 0..3u8 {
            let switched = Arc::new(AtomicBool::new(false));
            let sm_seals = Arc::new(AtomicUsize::new(0));
            let en2_seen_token = Arc::new(AtomicU64::new(0));
            let en2_seen_seq = Arc::new(Mutex::new(EntrySequence::NONE));

            // EN1: rejects Epoch 1 appends with typed `ErrorCode::ReplicationTimeout`.
            let en1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let en1_addr = en1_listener.local_addr().unwrap().to_string();
            let switched_en1 = Arc::clone(&switched);
            let en1_srv = tokio::spawn(async move {
                while let Ok((sock, _)) = en1_listener.accept().await {
                    let sw = Arc::clone(&switched_en1);
                    tokio::spawn(async move {
                        let (rh, wh) = sock.into_split();
                        let mut reader = FramedRead::new(rh, FrameCodec);
                        let mut writer = FramedWrite::new(wh, FrameCodec);
                        while let Some(Ok(req)) = reader.next().await {
                            let (request_id, stream_id, epoch) = match req.variable_header {
                                VariableHeader::Append {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ..
                                }
                                | VariableHeader::AppendBatch {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ..
                                } => (request_id, stream_id, epoch),
                                _ => break,
                            };
                            if sm_pre_healed {
                                sw.store(true, Ordering::SeqCst);
                            }
                            let resp = Frame::append_ack_error(
                                request_id,
                                stream_id,
                                epoch,
                                ExtentId(1),
                                ErrorCode::ReplicationTimeout,
                                "replication timeout",
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });

            // EN2: healthy successor for Epoch 2.
            let en2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let en2_addr = en2_listener.local_addr().unwrap().to_string();
            let tok_srv = Arc::clone(&en2_seen_token);
            let seq_srv = Arc::clone(&en2_seen_seq);
            let en2_srv = tokio::spawn(async move {
                while let Ok((sock, _)) = en2_listener.accept().await {
                    let tok_srv = Arc::clone(&tok_srv);
                    let seq_srv = Arc::clone(&seq_srv);
                    tokio::spawn(async move {
                        let (rh, wh) = sock.into_split();
                        let mut reader = FramedRead::new(rh, FrameCodec);
                        let mut writer = FramedWrite::new(wh, FrameCodec);
                        while let Some(Ok(req)) = reader.next().await {
                            tok_srv.store(req.writer_token(), Ordering::SeqCst);
                            let resp = match req.variable_header {
                                VariableHeader::Append {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    offset_span,
                                    sequence,
                                    ..
                                } => {
                                    *seq_srv.lock() = sequence;
                                    Frame::new(
                                        VariableHeader::AppendAck {
                                            request_id,
                                            stream_id,
                                            epoch,
                                            extent_id: ExtentId(2),
                                            offset: Offset(10),
                                            offset_span,
                                            timestamp_ms: 500,
                                            trim_offset: 0,
                                        },
                                        None,
                                    )
                                }
                                VariableHeader::AppendBatch {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    entry_count,
                                    sequences,
                                    ..
                                } => {
                                    if let Some(first) = sequences.first().copied() {
                                        *seq_srv.lock() = first;
                                    }
                                    Frame::new(
                                        VariableHeader::AppendBatchAck {
                                            request_id,
                                            stream_id,
                                            epoch,
                                            extent_id: ExtentId(2),
                                            base_offset: Offset(10),
                                            entry_count,
                                            offset_span: entry_count,
                                            timestamp_ms: 500,
                                            timestamp_type: TimestampType::LogAppendTime,
                                            trim_offset: 0,
                                        },
                                        None,
                                    )
                                }
                                _ => break,
                            };
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });

            // SM: starts at EN1 (Epoch 1); advances to EN2 (Epoch 2) either when
            // `sm_pre_healed` flips `switched` or upon `SealStreamManagerRequest`.
            let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let sm_addr = sm_listener.local_addr().unwrap().to_string();
            let sw_sm = Arc::clone(&switched);
            let seals_sm = Arc::clone(&sm_seals);
            let en1_sm = en1_addr.clone();
            let en2_sm = en2_addr.clone();
            let sm_srv = tokio::spawn(async move {
                while let Ok((sock, _)) = sm_listener.accept().await {
                    let sw = Arc::clone(&sw_sm);
                    let seals = Arc::clone(&seals_sm);
                    let a1 = en1_sm.clone();
                    let a2 = en2_sm.clone();
                    tokio::spawn(async move {
                        let (rh, wh) = sock.into_split();
                        let mut reader = FramedRead::new(rh, FrameCodec);
                        let mut writer = FramedWrite::new(wh, FrameCodec);
                        while let Some(Ok(req)) = reader.next().await {
                            let resp = match req.variable_header {
                                VariableHeader::DescribeStream {
                                    request_id,
                                    stream_id,
                                    ..
                                } => {
                                    let (ep, eid, addr) = if sw.load(Ordering::SeqCst) {
                                        (Epoch(2), 2, a2.clone())
                                    } else {
                                        (Epoch(1), 1, a1.clone())
                                    };
                                    Frame::new(
                                        VariableHeader::DescribeStreamResp {
                                            request_id,
                                            stream_id,
                                            extents: vec![ExtentInfo {
                                                extent_id: eid,
                                                start_offset: 0,
                                                end_offset: 10,
                                                state: ExtentState::Mutable,
                                                epoch: ep,
                                                replicas: vec![ReplicaDetail {
                                                    node_addr: addr,
                                                    role: 0,
                                                    is_alive: true,
                                                }],
                                                s3_key: None,
                                                first_timestamp_ms: 0,
                                                max_timestamp_ms: 0,
                                            }],
                                        },
                                        None,
                                    )
                                }
                                VariableHeader::SealStreamManagerRequest {
                                    request_id,
                                    stream_id,
                                    ..
                                } => {
                                    seals.fetch_add(1, Ordering::SeqCst);
                                    sw.store(true, Ordering::SeqCst);
                                    Frame::new(
                                        VariableHeader::SealStreamManagerResp {
                                            request_id,
                                            stream_id,
                                            offset: Offset(10),
                                            new_epoch: Epoch(2),
                                            primary_addr: Bytes::from(a2.clone()),
                                        },
                                        None,
                                    )
                                }
                                _ => break,
                            };
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });

            let client =
                ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_millis(500));

            match path_kind {
                0 => {
                    let res = client
                        .append_entry(StreamId(7), Bytes::from_static(b"v"), 1, 100)
                        .await
                        .expect("append_entry must recover after ReplicationTimeout");
                    assert_eq!(res.epoch, Epoch(2));
                }
                1 => {
                    let res = client
                        .append_batch(
                            StreamId(7),
                            &[Bytes::from_static(b"a"), Bytes::from_static(b"b")],
                        )
                        .await
                        .expect("append_batch must recover after ReplicationTimeout");
                    assert_eq!(res.epoch, Epoch(2));
                }
                _ => {
                    let seq = EntrySequence {
                        producer_id: 1,
                        producer_epoch: 2,
                        base_sequence: 11,
                    };
                    let entries = [AppendEntryInput {
                        payload: Bytes::from_static(b"wal"),
                        offset_span: 1,
                        timestamp_ms: 100,
                        sequence: Some(seq),
                    }];
                    let (enq_tx, enq_rx) = oneshot::channel();
                    let res = client
                        .append_entries_with_writer_token(StreamId(7), &entries, 77, Some(enq_tx))
                        .await
                        .expect(
                            "append_entries_with_writer_token must recover after ReplicationTimeout",
                        );
                    assert_eq!(res.epoch, Epoch(2));
                    assert!(
                        enq_rx.await.is_ok(),
                        "on_enqueued notification must fire on dispatch"
                    );
                    assert_eq!(en2_seen_token.load(Ordering::SeqCst), 77);
                    assert_eq!(*en2_seen_seq.lock(), seq);
                }
            }

            let expected_seals = usize::from(!sm_pre_healed);
            assert_eq!(
                sm_seals.load(Ordering::SeqCst),
                expected_seals,
                "pre_healed={sm_pre_healed} path={path_kind}: unexpected seal count"
            );

            sm_srv.abort();
            en1_srv.abort();
            en2_srv.abort();
        }
    }
}
