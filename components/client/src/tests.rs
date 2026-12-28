use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{Epoch, ErrorCode, ExtentId, StreamId};
use rpc::frame::Frame;

use crate::StreamClient;

#[test]
fn maps_not_primary_response_to_domain_error() {
    let response = Frame::append_ack_error(
        1,
        StreamId(9),
        Epoch(3),
        ExtentId(7),
        ErrorCode::NotPrimary,
        "this extent node is not the stream primary",
    );

    let error = StreamClient::check_error(&response).unwrap_err();
    assert!(matches!(
        error,
        StorageError::NotPrimary {
            stream_id: StreamId(9),
            epoch: Epoch(3),
            ..
        }
    ));
}

/// A timed out request must not leak its waiter, even when sharing a writev.
#[tokio::test]
async fn pipelined_append_timeout_cleans_pending_map() {
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    // Blackhole server: drains bytes but never sends any response frame.
    let blackhole = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            while sock.read(&mut buf).await.unwrap_or(0) > 0 {}
        }
    });

    let client = Arc::new(
        StreamClient::connect(&addr, Duration::from_secs(2), Duration::from_millis(120))
            .await
            .expect("connect to blackhole server"),
    );

    let mut futs = Vec::new();
    for i in 0..8u32 {
        let c = Arc::clone(&client);
        futs.push(tokio::spawn(async move {
            c.append(StreamId(77), Epoch(1), Bytes::from(format!("rec-{i}")))
                .await
        }));
    }

    for f in futs {
        let res = f.await.unwrap();
        assert!(
            matches!(res, Err(StorageError::Network { .. })),
            "expected RPC timeout Network error, got {res:?}"
        );
    }

    let remaining = client.pending_len();
    assert_eq!(
        remaining, 0,
        "CARBON-014: inner.pending must have 0 leaked entries after pipelined append timeouts"
    );

    blackhole.abort();
}

/// Regression test for the stale-socket EOF-before-send race:
/// When the remote server closes the TCP connection while no request is in
/// flight (`reader_task` exits on EOF), a subsequent `send_frame()` must
/// fail immediately with `StorageError::Network` instead of stalling for
/// the full `request_timeout`.
#[tokio::test]
async fn send_frame_fails_fast_after_peer_eof_without_waiting_for_timeout() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let accept_task = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        // Immediately close server side cleanly (TCP FIN) with no in-flight requests.
        drop(sock);
    });

    let client = StreamClient::connect(&addr, Duration::from_secs(2), Duration::from_secs(5))
        .await
        .expect("connect to ephemeral listener");

    accept_task.await.unwrap();
    // Give reader_task a moment to observe EOF and exit.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        client.is_closed(),
        "client must mark itself closed after peer EOF"
    );

    let t0 = std::time::Instant::now();
    let res = client
        .append(StreamId(1), Epoch(1), Bytes::from_static(b"after-eof"))
        .await;
    let elapsed = t0.elapsed();

    assert!(
        matches!(res, Err(StorageError::Network { .. })),
        "expected fast Network error after peer EOF, got {res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(200),
        "expected fast failure (<200ms), but waited {elapsed:?} (request_timeout=5s)"
    );
    assert_eq!(client.pending_len(), 0);
}

/// Regression test for `writer_task` failing with a write error while a
/// request is already registered in `inner.pending`: `writer_task` must
/// drain `pending` immediately rather than leaving the caller to time out.
#[tokio::test]
async fn send_frame_fails_fast_when_peer_drops_concurrently() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(sock);
    });

    let client = StreamClient::connect(&addr, Duration::from_secs(2), Duration::from_secs(5))
        .await
        .expect("connect");

    let t0 = std::time::Instant::now();
    let res = client
        .append(StreamId(2), Epoch(1), Bytes::from_static(b"in-flight"))
        .await;
    let elapsed = t0.elapsed();

    server.await.unwrap();
    assert!(
        matches!(res, Err(StorageError::Network { .. })),
        "expected Network error when peer drops, got {res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(300),
        "expected fast failure (<300ms), but waited {elapsed:?}"
    );
    assert_eq!(client.pending_len(), 0);
}

/// Issue 02 regression: when SM #1 accepts TCP and drops on the RPC while SM #2
/// is healthy, `ClusterClient::describe_stream` must rotate to SM #2 instead of
/// retrying SM #1 forever.
#[tokio::test]
async fn cluster_client_rotates_past_failed_sm_endpoint() {
    use common::types::{ExtentInfo, ExtentState, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = bad_listener.local_addr().unwrap().to_string();
    let bad_task = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = bad_listener.accept().await else {
                break;
            };
            // Read request frame, then immediately drop socket without replying.
            let mut reader = FramedRead::new(sock, rpc::codec::FrameCodec);
            let _ = reader.next().await;
            drop(reader);
        }
    });

    let good_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let good_addr = good_listener.local_addr().unwrap().to_string();
    let good_task = tokio::spawn(async move {
        let (sock, _) = good_listener.accept().await.unwrap();
        let (rh, wh) = sock.into_split();
        let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
        let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
        while let Some(Ok(req)) = reader.next().await {
            let resp = Frame::new(
                rpc::frame::VariableHeader::DescribeStreamResp {
                    request_id: req.request_id(),
                    stream_id: StreamId(7),
                    extents: vec![ExtentInfo {
                        extent_id: 1,
                        start_offset: 0,
                        end_offset: 0,
                        state: ExtentState::Mutable,
                        epoch: Epoch(1),
                        replicas: vec![ReplicaDetail {
                            node_addr: "127.0.0.1:9999".to_string(),
                            role: 0,
                            is_alive: true,
                        }],
                        s3_key: None,
                        first_timestamp_ms: 0,
                        max_timestamp_ms: 0,
                    }],
                },
                None,
            );
            let _ = writer.send(resp).await;
        }
    });

    let client = crate::ClusterClient::new(vec![bad_addr, good_addr]);
    let exts = client
        .describe_stream(StreamId(7), 1)
        .await
        .expect("must rotate past failing SM #1 to healthy SM #2");
    assert_eq!(exts.len(), 1);
    assert_eq!(exts[0].extent_id, 1);

    bad_task.abort();
    good_task.abort();
}

/// Issue 03 regression: `wait_stream_ready` must NOT accept an
/// `Immutable` predecessor while a successor epoch is still registering.
#[tokio::test]
async fn wait_stream_ready_rejects_immutable_predecessor_until_mutable_appears() {
    use common::types::{ExtentInfo, ExtentState, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);

    let srv = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let (rh, wh) = sock.into_split();
        let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
        let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
        while let Some(Ok(req)) = reader.next().await {
            let n = calls_srv.fetch_add(1, Ordering::SeqCst);
            let ext = if n == 0 {
                // First response: only an Immutable predecessor at Epoch 1.
                ExtentInfo {
                    extent_id: 9,
                    start_offset: 0,
                    end_offset: 10,
                    state: ExtentState::Immutable,
                    epoch: Epoch(1),
                    replicas: vec![ReplicaDetail {
                        node_addr: "127.0.0.1:9001".to_string(),
                        role: 0,
                        is_alive: true,
                    }],
                    s3_key: None,
                    first_timestamp_ms: 0,
                    max_timestamp_ms: 0,
                }
            } else {
                // Second response: successor Mutable extent 10 at Epoch 2 is Ready.
                ExtentInfo {
                    extent_id: 10,
                    start_offset: 10,
                    end_offset: 10,
                    state: ExtentState::Mutable,
                    epoch: Epoch(2),
                    replicas: vec![ReplicaDetail {
                        node_addr: "127.0.0.1:9002".to_string(),
                        role: 0,
                        is_alive: true,
                    }],
                    s3_key: None,
                    first_timestamp_ms: 0,
                    max_timestamp_ms: 0,
                }
            };
            let resp = Frame::new(
                rpc::frame::VariableHeader::DescribeStreamResp {
                    request_id: req.request_id(),
                    stream_id: StreamId(9),
                    extents: vec![ext],
                },
                None,
            );
            let _ = writer.send(resp).await;
        }
    });

    let client = crate::ClusterClient::new(vec![addr]);
    let (eid, ep, pri) = client
        .wait_stream_ready(StreamId(9), Duration::from_secs(2))
        .await
        .expect("must wait for Mutable successor");
    assert_eq!(eid, ExtentId(10));
    assert_eq!(ep, Epoch(2));
    assert_eq!(pri, "127.0.0.1:9002");
    assert!(calls.load(Ordering::SeqCst) >= 2);

    srv.abort();
}

/// Issue 04 regression: `wait_stream_ready` must bound the entire
/// operation (connect + RPC + retry + backoff) to the requested timeout even
/// against a completely silent manager.
#[tokio::test]
async fn wait_stream_ready_bounds_total_deadline_against_silent_sm() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let _silent = tokio::spawn(async move {
        let (_sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    let client = crate::ClusterClient::new(vec![addr]);
    let t0 = std::time::Instant::now();
    let res = client
        .wait_stream_ready(StreamId(1), Duration::from_millis(40))
        .await;
    let elapsed = t0.elapsed();
    assert!(res.is_err());
    assert!(
        elapsed < Duration::from_millis(250),
        "wait_stream_ready(40ms) must bound silent SM within <250ms (took {elapsed:?})"
    );
}

/// Issue 05 regression: externally cancelled requests (e.g. outer timeout or
/// losing hedged read) must remove their pending waiters without closing the
/// live socket.
#[tokio::test]
async fn cancelled_requests_clean_up_pending_waiters_on_live_socket() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let _silent = tokio::spawn(async move {
        let (_sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    let client = StreamClient::connect(&addr, Duration::from_secs(2), Duration::from_secs(5))
        .await
        .expect("connect");

    for _ in 0..5 {
        let res = tokio::time::timeout(
            Duration::from_millis(12),
            client.describe_stream(StreamId(1), 1, client.request_timeout()),
        )
        .await;
        assert!(res.is_err(), "outer timeout should cancel silent RPC");
    }

    assert!(!client.is_closed(), "live socket must remain open");
    assert_eq!(
        client.pending_len(),
        0,
        "cancelled requests must not leak pending waiters on live socket"
    );
}

/// Regression (#1): `StreamClient::default_repair_timeout` must allow at least the 30s
/// timeout floor (matching SM's router forwarding budget) rather than failing
/// prematurely at a short default `request_timeout` (e.g. 10s in `lsctl`).
#[tokio::test]
async fn repair_stream_applies_minimum_30s_timeout_floor() {
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use rpc::frame::VariableHeader;
    use tokio::net::TcpListener;
    use tokio_util::codec::Framed;

    assert!(
        StreamClient::MIN_REPAIR_STREAM_TIMEOUT >= Duration::from_secs(30),
        "MIN_REPAIR_STREAM_TIMEOUT must match SM router's 30s budget"
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let server = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut framed = Framed::new(sock, FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    if let VariableHeader::RepairStream { request_id, .. } = frame.variable_header {
                        // Delay longer than the client's 60ms default request_timeout.
                        tokio::time::sleep(Duration::from_millis(160)).await;
                        let resp = Frame::new(
                            VariableHeader::RepairStreamResp {
                                request_id,
                                results: Vec::new(),
                            },
                            None,
                        );
                        let _ = framed.send(resp).await;
                    }
                }
            });
        }
    });

    let client = StreamClient::connect(&addr, Duration::from_secs(2), Duration::from_millis(60))
        .await
        .expect("connect");

    assert_eq!(
        client.default_repair_timeout(),
        StreamClient::MIN_REPAIR_STREAM_TIMEOUT
    );
    let long_timeout = StreamClient::MIN_REPAIR_STREAM_TIMEOUT + Duration::from_secs(1);
    let long_client = StreamClient::connect(&addr, crate::DEFAULT_CONNECT_TIMEOUT, long_timeout)
        .await
        .expect("connect with a longer request timeout");
    assert_eq!(long_client.default_repair_timeout(), long_timeout);

    // The normal repair budget permits a 160ms response despite the 60ms request timeout.
    let res = client
        .repair_stream(
            StreamId(1),
            None,
            false,
            true,
            false,
            client.default_repair_timeout(),
        )
        .await
        .expect("repair_stream should honor 30s minimum timeout floor");
    assert!(res.is_empty());

    // Explicit short override still times out as requested.
    let short_err = client
        .repair_stream(
            StreamId(1),
            None,
            false,
            true,
            false,
            Duration::from_millis(50),
        )
        .await;
    assert!(
        short_err.is_err(),
        "explicit 50ms timeout should expire before 160ms server reply"
    );

    server.abort();
}

#[tokio::test]
async fn read_reseeks_when_rollover_metadata_lags_committed_tail() {
    use common::types::{ExtentInfo, ExtentState, Offset, ROLE_PRIMARY, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use rpc::frame::VariableHeader;
    use tokio::net::TcpListener;
    use tokio_util::codec::Framed;

    let sm = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = en.local_addr().unwrap().to_string();
    let client = crate::ClusterClient::new(vec![sm.local_addr().unwrap().to_string()]);
    let sid = StreamId(7);
    let manager = tokio::spawn(async move {
        let mut io = Framed::new(sm.accept().await.unwrap().0, FrameCodec);
        for id in [1, 1, 2, 2] {
            let req = io.next().await.unwrap().unwrap();
            let VariableHeader::Seek { offset, .. } = req.variable_header else {
                panic!("expected seek");
            };
            let info = ExtentInfo {
                extent_id: id,
                start_offset: if id == 1 { 0 } else { 63 },
                end_offset: 0,
                epoch: Epoch(1),
                state: ExtentState::Mutable,
                replicas: vec![ReplicaDetail {
                    node_addr: addr.clone(),
                    role: ROLE_PRIMARY,
                    is_alive: true,
                }],
                s3_key: None,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
            };
            io.send(Frame::new(
                VariableHeader::SeekResp {
                    request_id: req.request_id(),
                    stream_id: sid,
                    offset,
                    extents: vec![info],
                },
                None,
            ))
            .await
            .unwrap();
        }
    });
    let node = tokio::spawn(async move {
        let mut io = Framed::new(en.accept().await.unwrap().0, FrameCodec);
        for (id, at) in [(1, 63), (1, 63), (2, 63), (2, 64)] {
            let req = io.next().await.unwrap().unwrap();
            let VariableHeader::Read {
                extent_id, offset, ..
            } = req.variable_header
            else {
                panic!("expected read");
            };
            assert_eq!((extent_id, offset), (ExtentId(id), Offset(at)));
            let hit = id == 2 && at == 63;
            let payload = hit.then(|| Bytes::from_static(b"\0\0\0\x01\0\0\0\0\0\0\0\0\0\0\0\x01x"));
            io.send(Frame::new(
                VariableHeader::ReadResp {
                    request_id: req.request_id(),
                    stream_id: sid,
                    base_offset: offset,
                    entry_count: u32::from(hit),
                    high_watermark: Offset(64),
                    extent_sealed: id == 1,
                    is_active_primary: id == 2,
                },
                payload,
            ))
            .await
            .unwrap();
        }
    });
    let rows = client.read(sid, Offset(63), 1).await.unwrap();
    assert_eq!(rows.len(), 1, "sealed predecessor is not EOF");
    assert_eq!(rows[0].payload.as_ref(), b"x");
    assert!(client.read(sid, Offset(64), 1).await.unwrap().is_empty());
    manager.await.unwrap();
    node.await.unwrap();
}

#[tokio::test]
async fn one_entry_is_unpacked_and_releases_gate_before_ack() {
    use common::types::{EntrySequence, Offset};
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use rpc::frame::VariableHeader;
    use tokio::net::TcpListener;
    use tokio_util::codec::Framed;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let timeout = Duration::from_secs(2);
    let client = StreamClient::connect(
        &listener.local_addr().unwrap().to_string(),
        timeout,
        timeout,
    )
    .await
    .unwrap();
    let mut io = Framed::new(listener.accept().await.unwrap().0, FrameCodec);
    let (gate, ready) = tokio::sync::oneshot::channel();
    let sequence = EntrySequence {
        producer_id: 11,
        producer_epoch: 2,
        base_sequence: 17,
    };
    let entries = [crate::AppendEntryInput {
        payload: Bytes::from_static(b"encoded batch"),
        offset_span: 1000,
        timestamp_ms: 12,
        sequence: Some(sequence),
    }];
    let (ack, ()) = tokio::join!(
        client.append_entries(StreamId(3), Epoch(7), &entries, Some(gate)),
        async {
            tokio::time::timeout(timeout, ready).await.unwrap().unwrap();
            let req = tokio::time::timeout(timeout, io.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let VariableHeader::Append {
                request_id,
                stream_id,
                epoch,
                offset_span,
                timestamp_ms,
                sequence: actual,
            } = req.variable_header
            else {
                panic!("expected a single Append")
            };
            assert_eq!(
                (stream_id, epoch, offset_span, timestamp_ms, actual),
                (StreamId(3), Epoch(7), 1000, 12, sequence)
            );
            assert_eq!(req.payload.unwrap(), entries[0].payload);
            io.send(Frame::new(
                VariableHeader::AppendAck {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id: ExtentId(4),
                    offset: Offset(42000),
                    offset_span,
                    timestamp_ms: 123,
                    trim_offset: 10,
                },
                None,
            ))
            .await
            .unwrap();
        }
    );
    assert_eq!(
        ack.unwrap(),
        crate::AppendBatchResult {
            base_offset: Offset(42000),
            entry_count: 1,
            offset_span: 1000,
            timestamp_ms: 123,
            extent_id: ExtentId(4),
            epoch: Epoch(7),
            trim_offset: 10
        }
    );
    assert_eq!(client.pending_len(), 0);
}

/// Regression: concurrent callers hitting `ClusterClient::get_sm_client` while
/// no session is cached must single-flight onto one TCP connection instead of
/// opening one socket per caller and exhausting StreamManager's FD table.
#[tokio::test]
async fn cluster_client_single_flights_concurrent_sm_and_en_connects() {
    use common::types::{ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = sm_listener.local_addr().unwrap().to_string();
    let sm_accepts = Arc::new(AtomicUsize::new(0));
    let sm_accepts_srv = Arc::clone(&sm_accepts);

    let sm_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm_listener.accept().await {
            sm_accepts_srv.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = Frame::new(
                        rpc::frame::VariableHeader::SeekResp {
                            request_id: req.request_id(),
                            stream_id: StreamId(1),
                            offset: Offset(0),
                            extents: vec![ExtentInfo {
                                extent_id: 1,
                                start_offset: 0,
                                end_offset: 10,
                                state: ExtentState::Mutable,
                                epoch: Epoch(1),
                                replicas: vec![ReplicaDetail {
                                    node_addr: "127.0.0.1:9999".to_string(),
                                    role: 0,
                                    is_alive: true,
                                }],
                                s3_key: None,
                                first_timestamp_ms: 0,
                                max_timestamp_ms: 0,
                            }],
                        },
                        None,
                    );
                    if writer.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let en_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en_addr = en_listener.local_addr().unwrap().to_string();
    let en_accepts = Arc::new(AtomicUsize::new(0));
    let en_accepts_srv = Arc::clone(&en_accepts);

    let en_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = en_listener.accept().await {
            en_accepts_srv.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let _hold = sock;
                std::future::pending::<()>().await;
            });
        }
    });

    let client = Arc::new(crate::ClusterClient::new(vec![sm_addr]));
    let barrier = Arc::new(tokio::sync::Barrier::new(32));
    let mut handles = Vec::with_capacity(32);
    for _ in 0..32 {
        let c = Arc::clone(&client);
        let b = Arc::clone(&barrier);
        let ea = en_addr.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            let info = c.seek_extent(StreamId(1), Offset(0)).await.unwrap();
            assert_eq!(info.extent_id, 1);
            let _en = c.get_extent_node_client(&ea).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(
        sm_accepts.load(Ordering::SeqCst),
        1,
        "32 concurrent SM callers must share a single TCP connection"
    );
    assert_eq!(
        en_accepts.load(Ordering::SeqCst),
        1,
        "32 concurrent EN callers for the same address must share a single TCP connection"
    );

    sm_srv.abort();
    en_srv.abort();
}

/// Phase 1: `create_stream` rotates past pre-dispatch connection failures
/// (`Io` / refused) onto a healthy peer, evicts and propagates uncertain
/// post-dispatch transport failures without replaying the mutation, and
/// surfaces `StreamAlreadyExists` immediately without evicting a live session.
#[tokio::test]
async fn cluster_client_create_stream_rotates_on_connect_refusal_but_does_not_replay_uncertain() {
    use common::types::{ErrorCode, ExtentPolicy, StorageClass, TimestampType};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    // 1. Pre-dispatch connect refusal on SM1 rotates cleanly to SM2.
    let dead_addr = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().to_string()
    };
    let healthy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy_addr = healthy_listener.local_addr().unwrap().to_string();
    let healthy_accepts = Arc::new(AtomicUsize::new(0));
    let healthy_creates = Arc::new(AtomicUsize::new(0));
    let healthy_accepts_srv = Arc::clone(&healthy_accepts);
    let healthy_creates_srv = Arc::clone(&healthy_creates);
    let healthy_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = healthy_listener.accept().await {
            healthy_accepts_srv.fetch_add(1, Ordering::SeqCst);
            let creates = Arc::clone(&healthy_creates_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let n = creates.fetch_add(1, Ordering::SeqCst);
                    let resp = if n == 0 {
                        Frame::new(
                            VariableHeader::CreateStreamResp {
                                request_id: req.request_id(),
                                stream_id: StreamId(7),
                            },
                            None,
                        )
                    } else {
                        Frame::error_from_request(
                            &req,
                            ErrorCode::StreamAlreadyExists,
                            "stream already exists",
                            ExtentId(0),
                        )
                    };
                    if writer.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let client = crate::ClusterClient::new(vec![dead_addr, healthy_addr.clone()])
        .with_request_timeout(Duration::from_millis(120));

    let sid = client
        .create_stream(
            "s-pre-dispatch",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("pre-dispatch connect refusal must rotate to healthy SM2");
    assert_eq!(sid, StreamId(7));
    assert_eq!(healthy_creates.load(Ordering::SeqCst), 1);

    // Server error `StreamAlreadyExists` returns immediately without retrying or
    // evicting the live SM2 connection.
    let dup_err = client
        .create_stream(
            "s-pre-dispatch",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect_err("duplicate create_stream must surface StreamAlreadyExists");
    assert!(
        matches!(dup_err, StorageError::StreamAlreadyExists { .. }),
        "expected StreamAlreadyExists, got {dup_err:?}"
    );
    assert_eq!(healthy_creates.load(Ordering::SeqCst), 2);
    assert_eq!(
        healthy_accepts.load(Ordering::SeqCst),
        1,
        "server rejection must keep the live SM connection cached"
    );

    // 2. Post-dispatch uncertain failure on SM1 (accepts frame, drops reply)
    //    must evict SM1 and NOT replay CreateStream onto SM2.
    let drop_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let drop_addr = drop_listener.local_addr().unwrap().to_string();
    let drop_creates = Arc::new(AtomicUsize::new(0));
    let drop_creates_srv = Arc::clone(&drop_creates);
    let drop_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = drop_listener.accept().await {
            let creates = Arc::clone(&drop_creates_srv);
            tokio::spawn(async move {
                let (rh, _wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                if let Some(Ok(req)) = reader.next().await
                    && matches!(req.variable_header, VariableHeader::CreateStream { .. })
                {
                    creates.fetch_add(1, Ordering::SeqCst);
                    // Drop socket without replying (ambiguous commit).
                }
            });
        }
    });

    let sm2_creates_before = healthy_creates.load(Ordering::SeqCst);
    let client2 = crate::ClusterClient::new(vec![drop_addr, healthy_addr])
        .with_request_timeout(Duration::from_millis(120));
    let err = client2
        .create_stream(
            "s-uncertain",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect_err("ambiguous post-dispatch create failure must not replay");
    assert!(
        matches!(err, StorageError::Network { .. }),
        "expected Network error, got {err:?}"
    );
    assert_eq!(drop_creates.load(Ordering::SeqCst), 1);
    assert_eq!(
        healthy_creates.load(Ordering::SeqCst),
        sm2_creates_before,
        "uncertain CreateStream must NOT be replayed onto SM2"
    );

    // SM1 was evicted and rotated, so the *next* logical call lands on SM2.
    let next_err = client2
        .create_stream(
            "s-next",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect_err("SM2 responds StreamAlreadyExists on subsequent call");
    assert!(matches!(next_err, StorageError::StreamAlreadyExists { .. }));
    assert_eq!(
        healthy_creates.load(Ordering::SeqCst),
        sm2_creates_before + 1
    );

    drop_srv.abort();
    healthy_srv.abort();
}

/// Phase 1: `delete_stream` rotates on pre-dispatch refusal, preserves strict
/// `UnknownStream` without evicting a live session, and on post-dispatch drop
/// evicts the failed session, clears the uncertain route, and does not replay.
#[tokio::test]
async fn cluster_client_delete_stream_strict_and_no_uncertain_replay() {
    use common::types::{ErrorCode, ExtentInfo, ExtentState, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let dead_addr = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().to_string()
    };
    let sm2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm2_addr = sm2_listener.local_addr().unwrap().to_string();
    let sm2_accepts = Arc::new(AtomicUsize::new(0));
    let sm2_deletes = Arc::new(AtomicUsize::new(0));
    let sm2_accepts_srv = Arc::clone(&sm2_accepts);
    let sm2_deletes_srv = Arc::clone(&sm2_deletes);
    let sm2_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm2_listener.accept().await {
            sm2_accepts_srv.fetch_add(1, Ordering::SeqCst);
            let deletes = Arc::clone(&sm2_deletes_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::DeleteStream {
                            request_id,
                            stream_id,
                            ..
                        } => {
                            let n = deletes.fetch_add(1, Ordering::SeqCst);
                            if n == 0 {
                                Frame::new(
                                    VariableHeader::DeleteStreamResp {
                                        request_id,
                                        stream_id,
                                    },
                                    None,
                                )
                            } else {
                                Frame::error_from_request(
                                    &req,
                                    ErrorCode::UnknownStream,
                                    "unknown stream",
                                    ExtentId(0),
                                )
                            }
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

    // 1. Pre-dispatch refusal rotates to SM2; strict UnknownStream keeps SM2 cached.
    let client = crate::ClusterClient::new(vec![dead_addr, sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(120));
    client
        .delete_stream(StreamId(3))
        .await
        .expect("pre-dispatch refusal must rotate to SM2");
    let missing_err = client
        .delete_stream(StreamId(99))
        .await
        .expect_err("missing stream must return UnknownStream");
    assert!(matches!(missing_err, StorageError::UnknownStream { .. }));
    assert_eq!(sm2_deletes.load(Ordering::SeqCst), 2);
    assert_eq!(sm2_accepts.load(Ordering::SeqCst), 1);

    // 2. Post-dispatch drop on SM1 (after populating route cache via DescribeStream):
    //    evicts SM1, does NOT replay DeleteStream to SM2, and clears the cached route.
    let sm1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm1_addr = sm1_listener.local_addr().unwrap().to_string();
    let sm1_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm1_listener.accept().await {
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    match req.variable_header {
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            ..
                        } => {
                            let resp = Frame::new(
                                VariableHeader::DescribeStreamResp {
                                    request_id,
                                    stream_id,
                                    extents: vec![ExtentInfo {
                                        extent_id: 1,
                                        start_offset: 0,
                                        end_offset: 0,
                                        state: ExtentState::Mutable,
                                        epoch: Epoch(1),
                                        replicas: vec![ReplicaDetail {
                                            node_addr: "127.0.0.1:19991".to_string(),
                                            role: 0,
                                            is_alive: true,
                                        }],
                                        s3_key: None,
                                        first_timestamp_ms: 0,
                                        max_timestamp_ms: 0,
                                    }],
                                },
                                None,
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                        VariableHeader::DeleteStream { .. } => {
                            // Drop connection after receiving DeleteStream (ambiguous outcome).
                            break;
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    let client2 = crate::ClusterClient::new(vec![sm1_addr, sm2_addr])
        .with_request_timeout(Duration::from_millis(120));
    let _ = client2.describe_stream(StreamId(3), 1).await.unwrap();
    assert!(client2.routes.lock().await.contains_key(&StreamId(3)));

    let deletes_before = sm2_deletes.load(Ordering::SeqCst);
    let del_err = client2
        .delete_stream(StreamId(3))
        .await
        .expect_err("ambiguous post-dispatch delete must surface transport error");
    assert!(matches!(del_err, StorageError::Network { .. }));
    assert_eq!(
        sm2_deletes.load(Ordering::SeqCst),
        deletes_before,
        "uncertain DeleteStream must not replay onto SM2"
    );
    assert!(
        !client2.routes.lock().await.contains_key(&StreamId(3)),
        "uncertain delete must clear cached route"
    );

    sm1_srv.abort();
    sm2_srv.abort();
}

/// Phase 1: `ClusterClient::open` splits describe/create/resolve/readiness under
/// one deadline: adopts a committed stream after a lost create reply without
/// issuing a second unkeyed create, surfaces the ambiguous error if still absent,
/// and preserves `StreamReadyTimeout` when placement stays pending.
#[tokio::test]
async fn cluster_client_open_lost_create_reply_and_pending_timeout() {
    use common::types::{
        ErrorCode, ExtentInfo, ExtentPolicy, ExtentState, ReplicaDetail, StorageClass,
    };
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let ready_extent = ExtentInfo {
        extent_id: 1,
        start_offset: 0,
        end_offset: 0,
        state: ExtentState::Mutable,
        epoch: Epoch(1),
        replicas: vec![ReplicaDetail {
            node_addr: "127.0.0.1:19992".to_string(),
            role: 0,
            is_alive: true,
        }],
        s3_key: None,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
    };

    // SM1: answers UnknownStream to initial DescribeStreamByName, then accepts
    // CreateStream and drops the socket without replying.
    let sm1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm1_addr = sm1_listener.local_addr().unwrap().to_string();
    let sm1_creates = Arc::new(AtomicUsize::new(0));
    let sm1_creates_srv = Arc::clone(&sm1_creates);
    let sm1_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm1_listener.accept().await {
            let creates = Arc::clone(&sm1_creates_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    match req.variable_header {
                        VariableHeader::DescribeStream { .. } => {
                            let resp = Frame::error_from_request(
                                &req,
                                ErrorCode::UnknownStream,
                                "not found",
                                ExtentId(0),
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                        VariableHeader::CreateStream { .. } => {
                            creates.fetch_add(1, Ordering::SeqCst);
                            break;
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    // SM2: configurable whether the stream committed on SM1.
    let sm2_has_stream = Arc::new(AtomicBool::new(true));
    let sm2_creates = Arc::new(AtomicUsize::new(0));
    let sm2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm2_addr = sm2_listener.local_addr().unwrap().to_string();
    let sm2_has_srv = Arc::clone(&sm2_has_stream);
    let sm2_creates_srv = Arc::clone(&sm2_creates);
    let ready_ext_srv = ready_extent.clone();
    let sm2_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm2_listener.accept().await {
            let has = Arc::clone(&sm2_has_srv);
            let creates = Arc::clone(&sm2_creates_srv);
            let ext = ready_ext_srv.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::DescribeStream { request_id, .. } => {
                            if has.load(Ordering::SeqCst) {
                                Frame::new(
                                    VariableHeader::DescribeStreamResp {
                                        request_id,
                                        stream_id: StreamId(19),
                                        extents: vec![ext.clone()],
                                    },
                                    None,
                                )
                            } else {
                                Frame::error_from_request(
                                    &req,
                                    ErrorCode::UnknownStream,
                                    "still absent",
                                    ExtentId(0),
                                )
                            }
                        }
                        VariableHeader::CreateStream { .. } => {
                            creates.fetch_add(1, Ordering::SeqCst);
                            break;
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

    // Case A: SM1 committed then dropped reply; SM2 exposes committed stream ->
    // `open` adopts StreamId(19) without issuing a second CreateStream.
    let client_a = crate::ClusterClient::new(vec![sm1_addr.clone(), sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    let sid = client_a
        .open(
            "s-adopted",
            2,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .expect("open must adopt committed stream via re-describe on SM2");
    assert_eq!(sid, StreamId(19));
    assert_eq!(sm1_creates.load(Ordering::SeqCst), 1);
    assert_eq!(
        sm2_creates.load(Ordering::SeqCst),
        0,
        "open must not send a second unkeyed CreateStream"
    );

    // Case B: SM1 dropped reply and SM2 still reports UnknownStream -> must NOT
    // issue another unkeyed CreateStream; surfaces the ambiguous transport error.
    sm2_has_stream.store(false, Ordering::SeqCst);
    let client_b = crate::ClusterClient::new(vec![sm1_addr, sm2_addr])
        .with_request_timeout(Duration::from_millis(200));
    let err = client_b
        .open("s-absent", 2, StorageClass::Memory, ExtentPolicy::default())
        .await
        .expect_err("open must propagate ambiguous create error when stream is absent");
    assert!(matches!(err, StorageError::Network { .. }));
    assert_eq!(
        sm2_creates.load(Ordering::SeqCst),
        0,
        "absence after ambiguous create must not trigger another unkeyed create"
    );

    // Case C: placement remains Pending until deadline -> preserves StreamReadyTimeout
    // and never replays CreateStream.
    let pending_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pending_addr = pending_listener.local_addr().unwrap().to_string();
    let pending_creates = Arc::new(AtomicUsize::new(0));
    let pending_creates_srv = Arc::clone(&pending_creates);
    let pending_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = pending_listener.accept().await {
            let creates = Arc::clone(&pending_creates_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            ref stream_name,
                            ..
                        } => {
                            if stream_name.is_some() {
                                Frame::error_from_request(
                                    &req,
                                    ErrorCode::UnknownStream,
                                    "not found",
                                    ExtentId(0),
                                )
                            } else {
                                // Pending stream: empty extent list.
                                Frame::new(
                                    VariableHeader::DescribeStreamResp {
                                        request_id,
                                        stream_id,
                                        extents: Vec::new(),
                                    },
                                    None,
                                )
                            }
                        }
                        VariableHeader::CreateStream { request_id, .. } => {
                            creates.fetch_add(1, Ordering::SeqCst);
                            Frame::new(
                                VariableHeader::CreateStreamResp {
                                    request_id,
                                    stream_id: StreamId(21),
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

    let client_c = crate::ClusterClient::new(vec![pending_addr])
        .with_request_timeout(Duration::from_millis(60));
    let ready_err = client_c
        .open(
            "s-pending",
            2,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .expect_err("pending placement past deadline must return StreamReadyTimeout");
    assert!(
        matches!(ready_err, StorageError::StreamReadyTimeout { stream_id, .. } if stream_id == StreamId(21)),
        "expected StreamReadyTimeout(21), got {ready_err:?}"
    );
    assert_eq!(
        pending_creates.load(Ordering::SeqCst),
        1,
        "StreamReadyTimeout must not replay CreateStream"
    );

    sm1_srv.abort();
    sm2_srv.abort();
    pending_srv.abort();
}

/// Phase 1: `seal_for_recovery` and `seal_and_update_route` (via `append`)
/// fail over across SM peers while preserving the exact original expected epoch,
/// including after a lost reply to a successful seal.
#[tokio::test]
async fn cluster_client_seal_paths_failover_preserving_original_epoch() {
    use common::types::{ErrorCode, ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    // Mock EN2 (new primary for Epoch 2): answers QueryOffset(55) and AppendAck.
    let en2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en2_addr = en2_listener.local_addr().unwrap().to_string();
    let en2_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = en2_listener.accept().await {
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::QueryOffset {
                            request_id,
                            stream_id,
                            ..
                        } => Frame::new(
                            VariableHeader::QueryOffsetResp {
                                request_id,
                                stream_id,
                                offset: Offset(55),
                            },
                            None,
                        ),
                        VariableHeader::Append {
                            request_id,
                            stream_id,
                            epoch,
                            offset_span,
                            ..
                        } => Frame::new(
                            VariableHeader::AppendAck {
                                request_id,
                                stream_id,
                                epoch,
                                extent_id: ExtentId(2),
                                offset: Offset(55),
                                offset_span,
                                timestamp_ms: 1000,
                                trim_offset: 0,
                            },
                            None,
                        ),
                        _ => break,
                    };
                    if writer.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    // Mock EN1 (stale primary for Epoch 1): rejects Append with EpochSealed.
    let en1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en1_addr = en1_listener.local_addr().unwrap().to_string();
    let en1_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = en1_listener.accept().await {
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = Frame::error_from_request(
                        &req,
                        ErrorCode::EpochSealed,
                        "epoch sealed",
                        ExtentId(1),
                    );
                    if writer.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    // SM1: serves DescribeStream(Epoch 1, EN1), then drops the socket when
    // SealStreamManagerRequest(Epoch 1) arrives (simulating lost reply after commit).
    let sm1_seals = Arc::new(AtomicUsize::new(0));
    let sm1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm1_addr = sm1_listener.local_addr().unwrap().to_string();
    let sm1_seals_srv = Arc::clone(&sm1_seals);
    let en1_addr_sm1 = en1_addr.clone();
    let sm1_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm1_listener.accept().await {
            let seals = Arc::clone(&sm1_seals_srv);
            let pri = en1_addr_sm1.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    match req.variable_header {
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            ..
                        } => {
                            let resp = Frame::new(
                                VariableHeader::DescribeStreamResp {
                                    request_id,
                                    stream_id,
                                    extents: vec![ExtentInfo {
                                        extent_id: 1,
                                        start_offset: 0,
                                        end_offset: 55,
                                        state: ExtentState::Mutable,
                                        epoch: Epoch(1),
                                        replicas: vec![ReplicaDetail {
                                            node_addr: pri.clone(),
                                            role: 0,
                                            is_alive: true,
                                        }],
                                        s3_key: None,
                                        first_timestamp_ms: 0,
                                        max_timestamp_ms: 0,
                                    }],
                                },
                                None,
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                        VariableHeader::SealStreamManagerRequest { epoch, .. } => {
                            assert_eq!(epoch, Epoch(1), "SM1 must receive original Epoch(1)");
                            seals.fetch_add(1, Ordering::SeqCst);
                            break; // Lost reply after commit.
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    // SM2: receives retried Seal(Epoch 1) — verifying original epoch is preserved —
    // and returns Epoch(2) + EN2; DescribeStream also reports Epoch(2) + EN2.
    let sm2_seals = Arc::new(AtomicUsize::new(0));
    let sm2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm2_addr = sm2_listener.local_addr().unwrap().to_string();
    let sm2_seals_srv = Arc::clone(&sm2_seals);
    let en2_addr_sm2 = en2_addr.clone();
    let sm2_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm2_listener.accept().await {
            let seals = Arc::clone(&sm2_seals_srv);
            let pri = en2_addr_sm2.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::SealStreamManagerRequest {
                            request_id,
                            stream_id,
                            epoch,
                        } => {
                            assert_eq!(
                                epoch,
                                Epoch(1),
                                "retried seal on SM2 must preserve original Epoch(1)"
                            );
                            seals.fetch_add(1, Ordering::SeqCst);
                            Frame::new(
                                VariableHeader::SealStreamManagerResp {
                                    request_id,
                                    stream_id,
                                    new_epoch: Epoch(2),
                                    offset: Offset(55),
                                    primary_addr: Bytes::from(pri.clone()),
                                },
                                None,
                            )
                        }
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            ..
                        } => Frame::new(
                            VariableHeader::DescribeStreamResp {
                                request_id,
                                stream_id,
                                extents: vec![ExtentInfo {
                                    extent_id: 2,
                                    start_offset: 55,
                                    end_offset: 55,
                                    state: ExtentState::Mutable,
                                    epoch: Epoch(2),
                                    replicas: vec![ReplicaDetail {
                                        node_addr: pri.clone(),
                                        role: 0,
                                        is_alive: true,
                                    }],
                                    s3_key: None,
                                    first_timestamp_ms: 0,
                                    max_timestamp_ms: 0,
                                }],
                            },
                            None,
                        ),
                        _ => break,
                    };
                    if writer.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    // 1. `seal_for_recovery` failover across lost seal reply.
    let client_rec = crate::ClusterClient::new(vec![sm1_addr.clone(), sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    let (prev, cur, tail) = client_rec
        .seal_for_recovery(StreamId(5))
        .await
        .expect("seal_for_recovery must fail over and validate Epoch(2) + live primary tail");
    assert_eq!((prev, cur, tail), (Epoch(1), Epoch(2), Offset(55)));
    assert_eq!(sm1_seals.load(Ordering::SeqCst), 1);
    assert_eq!(sm2_seals.load(Ordering::SeqCst), 1);

    // 2. `seal_and_update_route` (triggered by `append` hitting EpochSealed on EN1).
    let client_app = crate::ClusterClient::new(vec![sm1_addr, sm2_addr])
        .with_request_timeout(Duration::from_millis(200));
    let _ = client_app.describe_stream(StreamId(5), 1).await.unwrap();
    let app_res = client_app
        .append(StreamId(5), Bytes::from_static(b"ok"))
        .await
        .expect("append must fail over seal_and_update_route from SM1 to SM2");
    assert_eq!(app_res.epoch, Epoch(2));
    assert_eq!(app_res.offset, Offset(55));
    assert_eq!(sm1_seals.load(Ordering::SeqCst), 2);
    assert_eq!(sm2_seals.load(Ordering::SeqCst), 2);

    sm1_srv.abort();
    sm2_srv.abort();
    en1_srv.abort();
    en2_srv.abort();
}

/// Phase 1: `query_primary_offset` SM fallback, `read` initial + follow-up seeks,
/// `lookup_timestamp`, and `fence_wal_writer` fail over across SM peers with
/// unchanged arguments and bounded retries.
#[tokio::test]
async fn cluster_client_read_offset_timestamp_and_fence_wal_failover() {
    use common::types::{ErrorCode, ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    // Mock EN returning 1 record for Read(stream=8, extent=1, offset=0).
    let en_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en_addr = en_listener.local_addr().unwrap().to_string();
    let en_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = en_listener.accept().await {
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    if let VariableHeader::Read {
                        request_id,
                        stream_id,
                        ..
                    } = req.variable_header
                    {
                        let mut body = bytes::BytesMut::new();
                        body.extend_from_slice(&2u32.to_be_bytes());
                        body.extend_from_slice(&1234u64.to_be_bytes());
                        body.extend_from_slice(&1u32.to_be_bytes());
                        body.extend_from_slice(b"hi");
                        let resp = Frame::new(
                            VariableHeader::ReadResp {
                                request_id,
                                stream_id,
                                base_offset: Offset(0),
                                entry_count: 1,
                                extent_sealed: false,
                                high_watermark: Offset(1),
                                is_active_primary: true,
                            },
                            Some(body.freeze()),
                        );
                        if writer.send(resp).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
    });

    // SM1: serves DescribeStream normally when requested, but drops QueryOffset,
    // Seek (or returns InvalidOffset once before dropping follow-up Seek),
    // SeekTimestamp, and FenceWalWriterRequest.
    let sm1_mode = Arc::new(AtomicUsize::new(0)); // 0=drop Seek, 1=InvalidOffset then drop follow-up Seek
    let sm1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm1_addr = sm1_listener.local_addr().unwrap().to_string();
    let sm1_mode_srv = Arc::clone(&sm1_mode);
    let en_addr_sm1 = en_addr.clone();
    let sm1_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm1_listener.accept().await {
            let mode = Arc::clone(&sm1_mode_srv);
            let pri = en_addr_sm1.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                let mut saw_invalid = false;
                while let Some(Ok(req)) = reader.next().await {
                    match req.variable_header {
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            ..
                        } => {
                            let extents = if mode.load(Ordering::SeqCst) == 1 {
                                vec![ExtentInfo {
                                    extent_id: 1,
                                    start_offset: 0,
                                    end_offset: 1,
                                    state: ExtentState::Mutable,
                                    epoch: Epoch(1),
                                    replicas: vec![ReplicaDetail {
                                        node_addr: pri.clone(),
                                        role: 0,
                                        is_alive: true,
                                    }],
                                    s3_key: None,
                                    first_timestamp_ms: 0,
                                    max_timestamp_ms: 0,
                                }]
                            } else {
                                Vec::new()
                            };
                            let resp = Frame::new(
                                VariableHeader::DescribeStreamResp {
                                    request_id,
                                    stream_id,
                                    extents,
                                },
                                None,
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                        VariableHeader::Seek { .. } => {
                            if mode.load(Ordering::SeqCst) == 1 && !saw_invalid {
                                saw_invalid = true;
                                let resp = Frame::error_from_request(
                                    &req,
                                    ErrorCode::InvalidOffset,
                                    "pending",
                                    ExtentId(0),
                                );
                                if writer.send(resp).await.is_err() {
                                    break;
                                }
                            } else {
                                break; // Drop socket on Seek / follow-up Seek.
                            }
                        }
                        VariableHeader::QueryOffset { .. }
                        | VariableHeader::SeekTimestamp { .. }
                        | VariableHeader::FenceWalWriterRequest { .. } => {
                            break; // Drop socket without replying.
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    // SM2: healthy peer answering all opcodes and validating FenceWalWriter args.
    let sm2_fences = Arc::new(AtomicUsize::new(0));
    let sm2_seeks = Arc::new(AtomicUsize::new(0));
    let sm2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm2_addr = sm2_listener.local_addr().unwrap().to_string();
    let sm2_fences_srv = Arc::clone(&sm2_fences);
    let sm2_seeks_srv = Arc::clone(&sm2_seeks);
    let en_addr_sm2 = en_addr.clone();
    let sm2_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm2_listener.accept().await {
            let fences = Arc::clone(&sm2_fences_srv);
            let seeks = Arc::clone(&sm2_seeks_srv);
            let pri = en_addr_sm2.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::QueryOffset {
                            request_id,
                            stream_id,
                            ..
                        } => Frame::new(
                            VariableHeader::QueryOffsetResp {
                                request_id,
                                stream_id,
                                offset: Offset(42),
                            },
                            None,
                        ),
                        VariableHeader::Seek {
                            request_id,
                            stream_id,
                            offset,
                        } => {
                            seeks.fetch_add(1, Ordering::SeqCst);
                            Frame::new(
                                VariableHeader::SeekResp {
                                    request_id,
                                    stream_id,
                                    offset,
                                    extents: vec![ExtentInfo {
                                        extent_id: 1,
                                        start_offset: 0,
                                        end_offset: 1,
                                        state: ExtentState::Mutable,
                                        epoch: Epoch(1),
                                        replicas: vec![ReplicaDetail {
                                            node_addr: pri.clone(),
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
                        VariableHeader::SeekTimestamp {
                            request_id,
                            stream_id,
                            timestamp_ms,
                        } => Frame::new(
                            VariableHeader::SeekTimestampResp {
                                request_id,
                                stream_id,
                                timestamp_ms,
                                trim_offset: 0,
                                exact_match: Some((Offset(12), Some(9999))),
                                extents: Vec::new(),
                            },
                            None,
                        ),
                        VariableHeader::FenceWalWriterRequest {
                            request_id,
                            stream_id,
                            writer_token,
                            expected_min_committed_end,
                        } => {
                            assert_eq!(writer_token, 7);
                            assert_eq!(expected_min_committed_end, 100);
                            fences.fetch_add(1, Ordering::SeqCst);
                            Frame::new(
                                VariableHeader::FenceWalWriterResp {
                                    request_id,
                                    stream_id,
                                    previous_epoch: Epoch(1),
                                    sealed_epoch: Epoch(2),
                                    committed_end: 100,
                                    writer_token,
                                    primary_addr: pri.clone(),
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

    // 1. query_primary_offset SM fallback failover.
    let c1 = crate::ClusterClient::new(vec![sm1_addr.clone(), sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    assert_eq!(
        c1.query_primary_offset(StreamId(8)).await.unwrap(),
        Offset(42)
    );

    // 2. Initial seek failover in read.
    let c2 = crate::ClusterClient::new(vec![sm1_addr.clone(), sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    let recs = c2.read(StreamId(8), Offset(0), 1).await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].payload.as_ref(), b"hi");

    // 3. Follow-up seek failover after InvalidOffset -> DescribeStream(Ready).
    sm1_mode.store(1, Ordering::SeqCst);
    let c3 = crate::ClusterClient::new(vec![sm1_addr.clone(), sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    let recs2 = c3.read(StreamId(8), Offset(0), 1).await.unwrap();
    assert_eq!(recs2.len(), 1);
    assert_eq!(sm2_seeks.load(Ordering::SeqCst), 2);

    // 4. lookup_timestamp failover.
    let c4 = crate::ClusterClient::new(vec![sm1_addr.clone(), sm2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    let ts = c4.lookup_timestamp(StreamId(8), 5000).await.unwrap();
    assert_eq!(ts.offset, Offset(12));
    assert_eq!(ts.matched_timestamp_ms, Some(9999));

    // 5. fence_wal_writer failover with exact original token & min_committed_end.
    let c5 = crate::ClusterClient::new(vec![sm1_addr, sm2_addr])
        .with_request_timeout(Duration::from_millis(200));
    let proof = c5.fence_wal_writer(StreamId(8), 7, 100).await.unwrap();
    assert_eq!(proof.sealed_epoch, Epoch(2));
    assert_eq!(proof.writer_token, 7);
    assert_eq!(sm2_fences.load(Ordering::SeqCst), 1);

    sm1_srv.abort();
    sm2_srv.abort();
    en_srv.abort();
}

/// Phase 1: single logical deadline across multi-endpoint exhaustion, final-attempt
/// eviction on single SM, non-blocking concurrent invalidation without evicting
/// a newer connection, slot contention bounding, and `with_request_timeout` on
/// already-connected `ClusterClient::connect`.
#[tokio::test]
async fn cluster_client_deadline_bounds_eviction_and_connected_timeout() {
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    // 1. Multi-endpoint exhaustion respects ONE logical deadline (not N × timeout):
    //    record the selected SM peer and sliced budget per attempt via an injected
    //    op that fails with Uncertain without waiting on a blackhole server, so
    //    the assertions do not depend on scheduler timing of server tasks under
    //    CI load.
    let bh1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bh1_addr = bh1.local_addr().unwrap().to_string();
    let bh1_srv = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = bh1.accept().await {
            held.push(sock);
        }
    });
    let bh2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bh2_addr = bh2.local_addr().unwrap().to_string();
    let bh2_srv = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = bh2.accept().await {
            held.push(sock);
        }
    });

    #[derive(Debug, Clone, Copy)]
    struct RecordedAttempt {
        peer_idx: Option<usize>,
        budget: Duration,
    }
    // Leave `request_timeout` at its 5s default so a regression that grants
    // each attempt a fresh configured timeout instead of slicing the explicit
    // deadline is caught as an oversized attempt budget.
    let multi = crate::ClusterClient::new(vec![bh1_addr.clone(), bh2_addr.clone()]);

    // The explicit deadline is independent of `request_timeout` and large enough
    // to survive CI scheduling jitter, while attempt 0 still consumes a known
    // slice so attempt 1 must shrink below the original deadline.
    let logical_budget = Duration::from_secs(1);
    let attempt_pause = Duration::from_millis(50);
    let attempts = Arc::new(parking_lot::Mutex::new(Vec::<RecordedAttempt>::new()));
    let attempts_cb = Arc::clone(&attempts);
    let budget_start = std::time::Instant::now();
    let dl = budget_start + logical_budget;
    let multi_ref = &multi;
    let max_attempts = multi.sm_retry_attempts();
    let slice_err: Result<(), StorageError> = multi
        .execute_sm(
            dl,
            max_attempts,
            crate::cluster::SmReplayPolicy::ReplayUncertain,
            move |_sm, budget| {
                let attempts_cb = Arc::clone(&attempts_cb);
                async move {
                    attempts_cb.lock().push(RecordedAttempt {
                        peer_idx: multi_ref.sm_current_idx_for_test(),
                        budget,
                    });
                    let elapsed = budget_start.elapsed();
                    if elapsed < attempt_pause {
                        tokio::time::sleep(attempt_pause - elapsed).await;
                    }
                    Err(crate::stream_client::SmRpcError::Uncertain(
                        common::errors::NetworkSnafu {
                            message: "simulated timeout",
                        }
                        .build(),
                    ))
                }
            },
        )
        .await;
    assert!(matches!(slice_err, Err(StorageError::Network { .. })));
    let recorded = attempts.lock().clone();
    assert_eq!(
        recorded.len(),
        max_attempts,
        "all attempts must run: {recorded:?}"
    );
    assert_eq!(
        recorded
            .iter()
            .map(|attempt| attempt.peer_idx)
            .collect::<Vec<_>>(),
        vec![Some(0), Some(1)],
        "each peer must be attempted once"
    );
    assert!(
        recorded[0].budget <= logical_budget / 2 + Duration::from_millis(5),
        "attempt 0 must reserve budget for peer 2, got {:?}",
        recorded[0].budget
    );
    assert!(
        recorded[0].budget >= logical_budget / 4,
        "attempt 0 budget must not be over-sliced, got {:?}",
        recorded[0].budget
    );
    assert!(
        recorded[1].budget <= logical_budget - attempt_pause + Duration::from_millis(5),
        "attempt 1 must receive only the remaining deadline slice, got {:?}",
        recorded[1].budget
    );
    assert!(
        recorded[1].budget >= logical_budget / 4,
        "attempt 1 budget must not be over-sliced, got {:?}",
        recorded[1].budget
    );

    // Real blackhole exhaustion with a short `request_timeout` stays bounded;
    // the timeout wrapper makes the hang guard effective.
    let ping_client = crate::ClusterClient::new(vec![bh1_addr.clone(), bh2_addr.clone()])
        .with_request_timeout(Duration::from_millis(200));
    let t0 = std::time::Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(2), ping_client.ping_sm())
        .await
        .expect("ping_sm hang guard exceeded")
        .expect_err("both SMs blackholed");
    let elapsed = t0.elapsed();
    assert!(matches!(err, StorageError::Network { .. }));
    assert!(
        elapsed < Duration::from_millis(1000),
        "2-endpoint exhaustion hang guard exceeded (took {elapsed:?})"
    );

    // 2. Final-attempt eviction on a single SM: hold the first `single_attempts`
    //    connections open while injected Uncertain failures exhaust all attempts,
    //    then serve replies on the next connection -> next call reconnects and succeeds.
    let flaky_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flaky_addr = flaky_listener.local_addr().unwrap().to_string();
    let single =
        crate::ClusterClient::new(vec![flaky_addr]).with_request_timeout(Duration::from_secs(1));
    let single_attempts = single.sm_retry_attempts();
    let flaky_accepts = Arc::new(AtomicUsize::new(0));
    let flaky_accepts_srv = Arc::clone(&flaky_accepts);
    let flaky_srv = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = flaky_listener.accept().await {
            let n = flaky_accepts_srv.fetch_add(1, Ordering::SeqCst);
            if n < single_attempts {
                // Keep the socket open so `is_closed()` remains false, proving
                // eviction is driven by `invalidate_sm_client_if` rather than EOF.
                held.push(sock);
            } else {
                tokio::spawn(async move {
                    let (rh, wh) = sock.into_split();
                    let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                    let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                    while let Some(Ok(req)) = reader.next().await {
                        let resp = Frame::new(
                            VariableHeader::DescribeNodeResp {
                                request_id: req.request_id(),
                                nodes: Vec::new(),
                            },
                            None,
                        );
                        if writer.send(resp).await.is_err() {
                            break;
                        }
                    }
                });
            }
        }
    });

    let attempted = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let attempted_cb = Arc::clone(&attempted);
    let evict_err: Result<(), StorageError> = single
        .execute_sm(
            std::time::Instant::now() + Duration::from_secs(1),
            single_attempts,
            crate::cluster::SmReplayPolicy::ReplayUncertain,
            move |sm, _budget| {
                let attempted_cb = Arc::clone(&attempted_cb);
                async move {
                    attempted_cb.lock().push(Arc::clone(&sm));
                    Err(crate::stream_client::SmRpcError::Uncertain(
                        common::errors::NetworkSnafu {
                            message: "simulated timeout",
                        }
                        .build(),
                    ))
                }
            },
        )
        .await;
    assert!(matches!(evict_err, Err(StorageError::Network { .. })));
    assert_eq!(
        single.sm_current_idx_for_test(),
        None,
        "final-attempt eviction must clear the cached session"
    );
    let attempted = attempted.lock().clone();
    assert_eq!(attempted.len(), single_attempts, "all attempts must run");
    for pair in attempted.windows(2) {
        assert!(
            !Arc::ptr_eq(&pair[0], &pair[1]),
            "each retry attempt must use a freshly connected session"
        );
    }
    let fresh = single.get_sm_client(None).await.unwrap();
    assert!(
        !Arc::ptr_eq(attempted.last().unwrap(), &fresh),
        "final-attempt eviction must drop the failed session"
    );
    tokio::time::timeout(Duration::from_secs(3), single.ping_sm())
        .await
        .expect("reconnect ping_sm hang guard exceeded")
        .expect("final-attempt eviction must allow next call to open a fresh connection");
    assert_eq!(flaky_accepts.load(Ordering::SeqCst), single_attempts + 1);

    // 3. `ClusterClient::connect(...).await?.with_request_timeout(short)` honors
    //    the short timeout on an already-connected client.
    let connected = crate::ClusterClient::connect(&bh1_addr)
        .await
        .expect("connect to blackhole listener")
        .with_request_timeout(Duration::from_millis(150));
    let t1 = std::time::Instant::now();
    let conn_err = tokio::time::timeout(Duration::from_secs(2), connected.ping_sm())
        .await
        .expect("connected ping_sm hang guard exceeded")
        .expect_err("blackholed SM");
    let conn_elapsed = t1.elapsed();
    assert!(matches!(conn_err, StorageError::Network { .. }));
    assert!(
        conn_elapsed < Duration::from_millis(1000),
        "with_request_timeout(150ms) must govern already-connected clients (took {conn_elapsed:?})"
    );

    // 4. Concurrent replacement: invalidating an old session never evicts a newer
    //    one and does not block while `sm_connect_gate` is held; slot contention
    //    bounds callers to their deadline.
    let healthy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy_addr = healthy_listener.local_addr().unwrap().to_string();
    let healthy_srv = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = healthy_listener.accept().await {
            held.push(sock);
        }
    });
    let gated = Arc::new(
        crate::ClusterClient::new(vec![healthy_addr])
            .with_request_timeout(Duration::from_millis(150)),
    );
    let old_sm = gated.get_sm_client(None).await.unwrap();
    gated.invalidate_sm_client_if(&old_sm);
    let new_sm = gated.get_sm_client(None).await.unwrap();
    assert!(!Arc::ptr_eq(&old_sm, &new_sm));

    // Hold `sm_connect_gate` to simulate an in-flight reconnect.
    let gate_guard = gated.sm_connect_gate.lock().await;
    // Invalidating `old_sm` must neither block on `sm_connect_gate` nor evict `new_sm`.
    gated.invalidate_sm_client_if(&old_sm);
    let still_new = gated.get_sm_client(None).await.unwrap();
    assert!(
        Arc::ptr_eq(&new_sm, &still_new),
        "stale invalidation must not evict a newer session"
    );

    // Evict `new_sm` so a concurrent caller hits `sm_connect_gate` contention and
    // times out bounded by its 150ms deadline.
    gated.invalidate_sm_client_if(&new_sm);
    let t2 = std::time::Instant::now();
    let gate_err = tokio::time::timeout(Duration::from_secs(2), gated.ping_sm())
        .await
        .expect("slot contention hang guard exceeded")
        .expect_err("slot contention timeout");
    let gate_elapsed = t2.elapsed();
    assert!(matches!(gate_err, StorageError::Network { .. }));
    assert!(
        gate_elapsed < Duration::from_millis(1000),
        "slot contention must respect 150ms deadline (took {gate_elapsed:?})"
    );
    drop(gate_guard);

    bh1_srv.abort();
    bh2_srv.abort();
    flaky_srv.abort();
    healthy_srv.abort();
}

/// Regression: `ClusterClient::open` must invalidate and rotate past a timed-out
/// StreamManager peer onto a healthy peer.
#[tokio::test]
async fn cluster_client_open_rotates_past_timed_out_sm_peer() {
    use common::types::{ExtentInfo, ExtentPolicy, ExtentState, ReplicaDetail, StorageClass};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let blackhole_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blackhole_addr = blackhole_listener.local_addr().unwrap().to_string();
    let blackhole_srv = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = blackhole_listener.accept().await {
            held.push(sock);
        }
    });

    let healthy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy_addr = healthy_listener.local_addr().unwrap().to_string();
    let healthy_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = healthy_listener.accept().await {
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                let ready_extent = ExtentInfo {
                    extent_id: 1,
                    start_offset: 0,
                    end_offset: 0,
                    state: ExtentState::Mutable,
                    epoch: Epoch(1),
                    replicas: vec![ReplicaDetail {
                        node_addr: "127.0.0.1:19999".to_string(),
                        role: 0,
                        is_alive: true,
                    }],
                    s3_key: None,
                    first_timestamp_ms: 0,
                    max_timestamp_ms: 0,
                };
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::DescribeStream { request_id, .. } => Frame::new(
                            VariableHeader::DescribeStreamResp {
                                request_id,
                                stream_id: StreamId(9),
                                extents: vec![ready_extent.clone()],
                            },
                            None,
                        ),
                        _ => break,
                    };
                    if writer.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let client = crate::ClusterClient::new(vec![blackhole_addr, healthy_addr])
        .with_request_timeout(Duration::from_millis(80));

    let sid = client
        .open("s-open", 2, StorageClass::Memory, ExtentPolicy::default())
        .await
        .expect("open must fail over past timed-out SM1 to SM2");
    assert_eq!(sid, StreamId(9));

    blackhole_srv.abort();
    healthy_srv.abort();
}

/// Finding #1 regression: cold-route and cached-route appends across all three
/// append paths (`append_entry`, `append_batch`, `append_entries_with_writer_token`)
/// must retain a full SM recovery budget after EN1 withholds its reply, switch to
/// SM's published successor EN2 without a spurious seal, and preserve writer_token,
/// EntrySequence, and `on_enqueued`.
#[tokio::test]
async fn cold_and_cached_append_paths_recover_after_en_timeout_without_spurious_seal() {
    use common::types::{EntrySequence, ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    for cold_start in [true, false] {
        for path_kind in 0..3u8 {
            let switched = Arc::new(AtomicBool::new(false));
            let sm_seals = Arc::new(AtomicUsize::new(0));
            let en2_seen_token = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let en2_seen_seq = Arc::new(parking_lot::Mutex::new(EntrySequence::NONE));

            // EN1: accepts append frame, flips SM to Epoch 2 + EN2, and withholds reply
            // so the EN append burns a full `request_timeout` before failing.
            let en1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let en1_addr = en1_listener.local_addr().unwrap().to_string();
            let switched_en1 = Arc::clone(&switched);
            let en1_srv = tokio::spawn(async move {
                while let Ok((sock, _)) = en1_listener.accept().await {
                    let sw = Arc::clone(&switched_en1);
                    tokio::spawn(async move {
                        let (rh, _wh) = sock.into_split();
                        let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                        if let Some(Ok(_req)) = reader.next().await {
                            sw.store(true, Ordering::SeqCst);
                        }
                        std::future::pending::<()>().await;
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
                        let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                        let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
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
                                            timestamp_type:
                                                common::types::TimestampType::LogAppendTime,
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

            // SM: publishes EN1 (Epoch 1) initially, then EN2 (Epoch 2) once EN1 stalls.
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
                        let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                        let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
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
                                VariableHeader::SealStreamManagerRequest { .. } => {
                                    seals.fetch_add(1, Ordering::SeqCst);
                                    break;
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

            let client = crate::ClusterClient::new(vec![sm_addr])
                .with_request_timeout(Duration::from_millis(60));
            if !cold_start {
                let _ = client.describe_stream(StreamId(3), 1).await.unwrap();
            }

            match path_kind {
                0 => {
                    let res = client
                        .append_entry(StreamId(3), Bytes::from_static(b"v"), 1, 100)
                        .await
                        .expect("append_entry must recover after EN1 timeout");
                    assert_eq!(res.epoch, Epoch(2));
                }
                1 => {
                    let res = client
                        .append_batch(
                            StreamId(3),
                            &[Bytes::from_static(b"a"), Bytes::from_static(b"b")],
                        )
                        .await
                        .expect("append_batch must recover after EN1 timeout");
                    assert_eq!(res.epoch, Epoch(2));
                }
                _ => {
                    let seq = EntrySequence {
                        producer_id: 9,
                        producer_epoch: 1,
                        base_sequence: 4,
                    };
                    let entries = [crate::AppendEntryInput {
                        payload: Bytes::from_static(b"wal"),
                        offset_span: 1,
                        timestamp_ms: 100,
                        sequence: Some(seq),
                    }];
                    let (enq_tx, enq_rx) = tokio::sync::oneshot::channel();
                    let res = client
                        .append_entries_with_writer_token(StreamId(3), &entries, 42, Some(enq_tx))
                        .await
                        .expect("append_entries_with_writer_token must recover after EN1 timeout");
                    assert_eq!(res.epoch, Epoch(2));
                    assert!(
                        enq_rx.await.is_ok(),
                        "on_enqueued notification must fire on dispatch"
                    );
                    assert_eq!(en2_seen_token.load(Ordering::SeqCst), 42);
                    assert_eq!(*en2_seen_seq.lock(), seq);
                }
            }

            assert_eq!(
                sm_seals.load(Ordering::SeqCst),
                0,
                "cold={cold_start} path={path_kind}: must use SM successor without spurious seal"
            );

            sm_srv.abort();
            en1_srv.abort();
            en2_srv.abort();
        }
    }
}

/// Finding #2 regression: cached `lookup_timestamp` must drop the `routes` lock
/// before EN I/O so `NotPrimary`/`EpochStale` never deadlocks on its own guard,
/// other streams can access `routes` concurrently, and a newer route installed
/// concurrently is not evicted.
#[tokio::test]
async fn cached_lookup_timestamp_does_not_deadlock_and_preserves_newer_route() {
    use common::types::{ErrorCode, Offset};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    for err_code in [ErrorCode::NotPrimary, ErrorCode::EpochStale] {
        let (en_entered_tx, en_entered_rx) = tokio::sync::oneshot::channel();
        let (en_release_tx, en_release_rx) = tokio::sync::oneshot::channel();
        let en_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let en_addr = en_listener.local_addr().unwrap().to_string();
        let en_srv = tokio::spawn(async move {
            let (sock, _) = en_listener.accept().await.unwrap();
            let (rh, wh) = sock.into_split();
            let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
            let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
            if let Some(Ok(req)) = reader.next().await {
                let _ = en_entered_tx.send(());
                let _ = en_release_rx.await;
                let resp = Frame::error_from_request(&req, err_code, "stale primary", ExtentId(0));
                let _ = writer.send(resp).await;
            }
        });

        let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sm_addr = sm_listener.local_addr().unwrap().to_string();
        let sm_srv = tokio::spawn(async move {
            while let Ok((sock, _)) = sm_listener.accept().await {
                tokio::spawn(async move {
                    let (rh, wh) = sock.into_split();
                    let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                    let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                    while let Some(Ok(req)) = reader.next().await {
                        if let VariableHeader::SeekTimestamp {
                            request_id,
                            stream_id,
                            timestamp_ms,
                        } = req.variable_header
                        {
                            let resp = Frame::new(
                                VariableHeader::SeekTimestampResp {
                                    request_id,
                                    stream_id,
                                    timestamp_ms,
                                    trim_offset: 0,
                                    exact_match: Some((Offset(77), Some(5000))),
                                    extents: Vec::new(),
                                },
                                None,
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        });

        let client = Arc::new(
            crate::ClusterClient::new(vec![sm_addr])
                .with_request_timeout(Duration::from_millis(500)),
        );
        client.routes.lock().await.insert(
            StreamId(10),
            crate::cluster::StreamRoute {
                epoch: Epoch(1),
                primary_addr: en_addr,
            },
        );

        let c_task = Arc::clone(&client);
        let lookup = tokio::spawn(async move { c_task.lookup_timestamp(StreamId(10), 5000).await });

        // Wait until EN RPC is actively in flight, then prove `routes` is NOT held:
        // another stream can access it and a concurrent refresh of StreamId(10) to
        // Epoch(2) succeeds and is preserved when EN1's stale error lands.
        en_entered_rx.await.unwrap();
        let refreshed_route = crate::cluster::StreamRoute {
            epoch: Epoch(2),
            primary_addr: "127.0.0.1:29999".to_string(),
        };
        {
            let mut routes = tokio::time::timeout(Duration::from_millis(100), client.routes.lock())
                .await
                .expect("routes lock must not be held across EN RPC");
            routes.insert(
                StreamId(11),
                crate::cluster::StreamRoute {
                    epoch: Epoch(1),
                    primary_addr: "127.0.0.1:29998".to_string(),
                },
            );
            routes.insert(StreamId(10), refreshed_route.clone());
        }

        let _ = en_release_tx.send(());
        let res = tokio::time::timeout(Duration::from_secs(1), lookup)
            .await
            .expect("cached lookup_timestamp must not deadlock")
            .unwrap()
            .expect("SM fallback must succeed");
        assert_eq!(res.offset, Offset(77));
        assert_eq!(res.matched_timestamp_ms, Some(5000));

        let cached_after = client
            .routes
            .lock()
            .await
            .get(&StreamId(10))
            .cloned()
            .unwrap();
        assert_eq!(
            (cached_after.epoch, cached_after.primary_addr),
            (refreshed_route.epoch, refreshed_route.primary_addr),
            "stale eviction must not discard a newer concurrent route refresh"
        );

        en_srv.abort();
        sm_srv.abort();
    }
}

/// Finding #3 regression: SM session publication and eviction update `(client, next_idx)`
/// atomically under one mutex so immediate eviction rotates to the next peer and a
/// stale eviction cannot remove a newer session.
#[tokio::test]
async fn sm_session_publication_and_eviction_rotate_atomically() {
    use tokio::net::TcpListener;

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap().to_string();
    let s1 = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = l1.accept().await {
            held.push(sock);
        }
    });
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a2 = l2.local_addr().unwrap().to_string();
    let (l2_accepted_tx, l2_accepted_rx) = tokio::sync::oneshot::channel();
    let s2 = tokio::spawn(async move {
        if let Ok((sock, _)) = l2.accept().await {
            let _ = l2_accepted_tx.send(());
            let _hold = sock;
            std::future::pending::<()>().await;
        }
    });

    let client = crate::ClusterClient::new(vec![a1.clone(), a2]);
    let c0 = std::sync::Arc::new(
        StreamClient::connect(&a1, Duration::from_secs(1), Duration::from_secs(1))
            .await
            .unwrap(),
    );
    client.publish_sm_client_for_test(std::sync::Arc::clone(&c0), 0);
    assert_eq!(client.sm_next_idx_for_test(), 0);

    // Immediate eviction rotates atomically to peer 1.
    client.invalidate_sm_client_if(&c0);
    assert_eq!(client.sm_next_idx_for_test(), 1);

    // Next acquisition targets peer 1 (`a2`), not failed peer 0 (`a1`).
    let c1 = client.get_sm_client(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), l2_accepted_rx)
        .await
        .expect("peer 2 must accept the connection")
        .unwrap();
    assert_eq!(client.sm_next_idx_for_test(), 1);

    // Stale eviction of `c0` must not remove `c1` or alter `next_idx`.
    client.invalidate_sm_client_if(&c0);
    let still_c1 = client.get_sm_client(None).await.unwrap();
    assert!(std::sync::Arc::ptr_eq(&c1, &still_c1));
    assert_eq!(client.sm_next_idx_for_test(), 1);

    s1.abort();
    s2.abort();
}

/// Finding #4, #7 & #10 regressions: `read_single_extent` bounds rollover
/// re-seeks and EN retry under one cumulative deadline, reports the same
/// timeout (`Network`) whether expiry occurs during EN read or rollover
/// backoff, reserves `ExtentImmutable` for exhausting rollover retries with
/// time remaining, and issues zero seeks after EN read timeout.
#[tokio::test]
async fn read_single_extent_bounds_rollover_and_en_retries_to_single_deadline() {
    use common::types::{ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    // EN behavior modes:
    //   0 = reply immediately with empty Mutable below HWM (rollover backoff expiry / retry exhaustion)
    //   1 = delay 80ms then reply with empty Mutable below HWM (expiry during EN read)
    //   2 = signal EN read receipt, then withhold reply (EN timeout -> no re-seek after expiry)
    let en_mode = Arc::new(AtomicUsize::new(0));
    let en_read_reached = Arc::new(AtomicBool::new(false));
    let en_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en_addr = en_listener.local_addr().unwrap().to_string();
    let en_mode_srv = Arc::clone(&en_mode);
    let en_reached_srv = Arc::clone(&en_read_reached);
    let en_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = en_listener.accept().await {
            let mode = Arc::clone(&en_mode_srv);
            let reached = Arc::clone(&en_reached_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    if let VariableHeader::Read {
                        request_id,
                        stream_id,
                        ..
                    } = req.variable_header
                    {
                        reached.store(true, Ordering::SeqCst);
                        match mode.load(Ordering::SeqCst) {
                            2 => {
                                // Withhold reply so the EN read times out and exhausts the deadline.
                                std::future::pending::<()>().await;
                            }
                            1 => {
                                tokio::time::sleep(Duration::from_millis(80)).await;
                            }
                            _ => {}
                        }
                        let resp = Frame::new(
                            VariableHeader::ReadResp {
                                request_id,
                                stream_id,
                                base_offset: Offset(0),
                                entry_count: 0,
                                extent_sealed: false,
                                high_watermark: Offset(5),
                                is_active_primary: true,
                            },
                            None,
                        );
                        if writer.send(resp).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
    });

    let seek_delay_ms = Arc::new(AtomicU64::new(20));
    let seeks = Arc::new(AtomicUsize::new(0));
    let seeks_after_en_read = Arc::new(AtomicUsize::new(0));
    let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = sm_listener.local_addr().unwrap().to_string();
    let seek_delay_srv = Arc::clone(&seek_delay_ms);
    let seeks_srv = Arc::clone(&seeks);
    let seeks_after_srv = Arc::clone(&seeks_after_en_read);
    let en_reached_sm = Arc::clone(&en_read_reached);
    let en_addr_sm = en_addr.clone();
    let sm_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm_listener.accept().await {
            let delay_ms = Arc::clone(&seek_delay_srv);
            let seeks = Arc::clone(&seeks_srv);
            let seeks_after = Arc::clone(&seeks_after_srv);
            let en_reached = Arc::clone(&en_reached_sm);
            let pri = en_addr_sm.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    if let VariableHeader::Seek {
                        request_id,
                        stream_id,
                        offset,
                    } = req.variable_header
                    {
                        seeks.fetch_add(1, Ordering::SeqCst);
                        if en_reached.load(Ordering::SeqCst) {
                            seeks_after.fetch_add(1, Ordering::SeqCst);
                        }
                        let d = delay_ms.load(Ordering::SeqCst);
                        if d > 0 {
                            tokio::time::sleep(Duration::from_millis(d)).await;
                        }
                        let resp = Frame::new(
                            VariableHeader::SeekResp {
                                request_id,
                                stream_id,
                                offset,
                                extents: vec![ExtentInfo {
                                    extent_id: 1,
                                    start_offset: 0,
                                    end_offset: 5,
                                    state: ExtentState::Mutable,
                                    epoch: Epoch(1),
                                    replicas: vec![ReplicaDetail {
                                        node_addr: pri.clone(),
                                        role: 0,
                                        is_alive: true,
                                    }],
                                    s3_key: None,
                                    first_timestamp_ms: 0,
                                    max_timestamp_ms: 0,
                                }],
                            },
                            None,
                        );
                        if writer.send(resp).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
    });

    // Case A1: Expiry during rollover backoff with delayed Seeks reports Network timeout.
    let client_a1 = crate::ClusterClient::new(vec![sm_addr.clone()])
        .with_request_timeout(Duration::from_millis(75));
    let t0 = std::time::Instant::now();
    let err_a1 = client_a1
        .read(StreamId(1), Offset(0), 1)
        .await
        .expect_err("rollover backoff expiry must return Network timeout");
    let elapsed_a1 = t0.elapsed();
    assert!(
        matches!(err_a1, StorageError::Network { .. }),
        "rollover backoff expiry must report Network timeout, got {err_a1:?}"
    );
    let rollover_seeks = seeks.load(Ordering::SeqCst);
    assert!(
        rollover_seeks <= 4,
        "cumulative 75ms deadline with 20ms seeks must not reset per rollover (saw {rollover_seeks} seeks in {elapsed_a1:?})"
    );
    assert!(elapsed_a1 < Duration::from_millis(500));

    // Case A2: Expiry during EN read (before returning empty Mutable below HWM)
    // reports the exact same Network timeout (never ExtentImmutable).
    seek_delay_ms.store(0, Ordering::SeqCst);
    en_mode.store(1, Ordering::SeqCst);
    en_read_reached.store(false, Ordering::SeqCst);
    seeks_after_en_read.store(0, Ordering::SeqCst);
    let client_a2 = crate::ClusterClient::new(vec![sm_addr.clone()])
        .with_request_timeout(Duration::from_millis(60));
    let err_a2 = client_a2
        .read(StreamId(1), Offset(0), 1)
        .await
        .expect_err("expiry during EN read must return Network timeout");
    assert!(
        matches!(err_a2, StorageError::Network { .. }),
        "expiry during EN read must report Network timeout, got {err_a2:?}"
    );
    assert!(en_read_reached.load(Ordering::SeqCst));
    assert_eq!(seeks_after_en_read.load(Ordering::SeqCst), 0);

    // Case A3: Exhausting all 7 rollover retries with time remaining returns ExtentImmutable.
    en_mode.store(0, Ordering::SeqCst);
    seek_delay_ms.store(0, Ordering::SeqCst);
    seeks.store(0, Ordering::SeqCst);
    let client_a3 = crate::ClusterClient::new(vec![sm_addr.clone()])
        .with_request_timeout(Duration::from_secs(2));
    let err_a3 = client_a3
        .read(StreamId(1), Offset(0), 1)
        .await
        .expect_err("exhausted rollover retries must return ExtentImmutable");
    assert!(
        matches!(err_a3, StorageError::ExtentImmutable { extent_id, .. } if extent_id == ExtentId(1)),
        "expected ExtentImmutable(1), got {err_a3:?}"
    );
    assert_eq!(
        seeks.load(Ordering::SeqCst),
        8,
        "initial seek + 7 rollover retries expected"
    );

    // Case B (Finding #7): Reply to initial Seek immediately (`0ms` delay), have
    // EN confirm receipt of `Read` and withhold its reply until EN read timeout;
    // assert EN was reached, read timed out, and ZERO seeks occurred after EN read.
    seek_delay_ms.store(0, Ordering::SeqCst);
    en_mode.store(2, Ordering::SeqCst);
    en_read_reached.store(false, Ordering::SeqCst);
    seeks_after_en_read.store(0, Ordering::SeqCst);
    let client_b =
        crate::ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_millis(60));
    let err_b = client_b
        .read(StreamId(1), Offset(0), 1)
        .await
        .expect_err("EN timeout must not trigger a post-deadline re-seek");
    assert!(matches!(err_b, StorageError::Network { .. }));
    assert!(
        en_read_reached.load(Ordering::SeqCst),
        "EN must have received the Read request"
    );
    assert_eq!(
        seeks_after_en_read.load(Ordering::SeqCst),
        0,
        "no Seek may be issued after EN Read timed out past the cumulative deadline"
    );

    sm_srv.abort();
    en_srv.abort();
}

/// Finding #5 regression: when initial `Seek` returns `InvalidOffset` without a
/// cached route and the `DescribeStream` refresh exhausts transport retries,
/// propagate the transport error instead of masking it as `InvalidOffset`, and
/// issue no extra `Seek`.
#[tokio::test]
async fn read_single_extent_propagates_refresh_transport_error_not_invalid_offset() {
    use common::types::{ErrorCode, Offset};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let seeks = Arc::new(AtomicUsize::new(0));
    let describes = Arc::new(AtomicUsize::new(0));
    let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = sm_listener.local_addr().unwrap().to_string();
    let seeks_srv = Arc::clone(&seeks);
    let describes_srv = Arc::clone(&describes);
    let sm_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm_listener.accept().await {
            let seeks = Arc::clone(&seeks_srv);
            let describes = Arc::clone(&describes_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    match req.variable_header {
                        VariableHeader::Seek { .. } => {
                            seeks.fetch_add(1, Ordering::SeqCst);
                            let resp = Frame::error_from_request(
                                &req,
                                ErrorCode::InvalidOffset,
                                "offset out of range",
                                ExtentId(0),
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                        VariableHeader::DescribeStream { .. } => {
                            describes.fetch_add(1, Ordering::SeqCst);
                            // Drop socket without replying to force transport failure.
                            break;
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    let client =
        crate::ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_millis(120));
    let err = client
        .read(StreamId(2), Offset(0), 1)
        .await
        .expect_err("failed refresh must propagate transport error");
    assert!(
        matches!(err, StorageError::Network { .. }),
        "expected transport Network error, got {err:?}"
    );
    assert_eq!(
        seeks.load(Ordering::SeqCst),
        1,
        "must not issue an extra Seek after refresh failure"
    );
    assert!(describes.load(Ordering::SeqCst) >= 1);

    sm_srv.abort();
}

/// Finding #6 regression: `seal_for_recovery` bounds both EN acquisition (slot
/// contention / connect) and the final live-primary tail query by the remaining
/// recovery deadline, never falling back to an SM offset estimate or issuing a
/// second epoch seal.
#[tokio::test]
async fn seal_for_recovery_bounds_en_acquisition_and_primary_tail_query() {
    use common::types::{ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    for stall_en_slot in [false, true] {
        // EN2 accepts TCP and withholds QueryOffset reply.
        let en2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let en2_addr = en2_listener.local_addr().unwrap().to_string();
        let en2_srv = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = en2_listener.accept().await {
                held.push(sock);
            }
        });

        let sealed = Arc::new(AtomicBool::new(false));
        let post_seal_polls = Arc::new(AtomicUsize::new(0));
        let sm_seals = Arc::new(AtomicUsize::new(0));
        let sm_query_offsets = Arc::new(AtomicUsize::new(0));
        let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sm_addr = sm_listener.local_addr().unwrap().to_string();
        let sealed_srv = Arc::clone(&sealed);
        let polls_srv = Arc::clone(&post_seal_polls);
        let seals_srv = Arc::clone(&sm_seals);
        let qo_srv = Arc::clone(&sm_query_offsets);
        let en2_sm = en2_addr.clone();
        let sm_srv = tokio::spawn(async move {
            while let Ok((sock, _)) = sm_listener.accept().await {
                let sealed = Arc::clone(&sealed_srv);
                let polls = Arc::clone(&polls_srv);
                let seals = Arc::clone(&seals_srv);
                let qo = Arc::clone(&qo_srv);
                let pri = en2_sm.clone();
                tokio::spawn(async move {
                    let (rh, wh) = sock.into_split();
                    let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                    let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                    while let Some(Ok(req)) = reader.next().await {
                        let resp = match req.variable_header {
                            VariableHeader::DescribeStream {
                                request_id,
                                stream_id,
                                ..
                            } => {
                                // Consume most of the 120ms recovery budget across
                                // Pending polls before publishing Epoch(2) so the
                                // remaining budget reaches EN2 (~40-50ms left).
                                let extents = if sealed.load(Ordering::SeqCst) {
                                    let p = polls.fetch_add(1, Ordering::SeqCst);
                                    if p < 3 {
                                        Vec::new()
                                    } else {
                                        vec![ExtentInfo {
                                            extent_id: 2,
                                            start_offset: 0,
                                            end_offset: 10,
                                            state: ExtentState::Mutable,
                                            epoch: Epoch(2),
                                            replicas: vec![ReplicaDetail {
                                                node_addr: pri.clone(),
                                                role: 0,
                                                is_alive: true,
                                            }],
                                            s3_key: None,
                                            first_timestamp_ms: 0,
                                            max_timestamp_ms: 0,
                                        }]
                                    }
                                } else {
                                    vec![ExtentInfo {
                                        extent_id: 1,
                                        start_offset: 0,
                                        end_offset: 10,
                                        state: ExtentState::Mutable,
                                        epoch: Epoch(1),
                                        replicas: vec![ReplicaDetail {
                                            node_addr: pri.clone(),
                                            role: 0,
                                            is_alive: true,
                                        }],
                                        s3_key: None,
                                        first_timestamp_ms: 0,
                                        max_timestamp_ms: 0,
                                    }]
                                };
                                Frame::new(
                                    VariableHeader::DescribeStreamResp {
                                        request_id,
                                        stream_id,
                                        extents,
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
                                sealed.store(true, Ordering::SeqCst);
                                Frame::new(
                                    VariableHeader::SealStreamManagerResp {
                                        request_id,
                                        stream_id,
                                        new_epoch: Epoch(2),
                                        offset: Offset(10),
                                        primary_addr: Bytes::from(pri.clone()),
                                    },
                                    None,
                                )
                            }
                            VariableHeader::QueryOffset { .. } => {
                                qo.fetch_add(1, Ordering::SeqCst);
                                break;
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
            crate::ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_secs(5));

        // In slot-stall subcase, hold the per-EN slot lock to stall EN acquisition.
        let held_slot = if stall_en_slot {
            let slot = Arc::new(tokio::sync::Mutex::new(None));
            client
                .en_pool
                .lock()
                .await
                .insert(en2_addr.clone(), Arc::clone(&slot));
            Some(slot.lock_owned().await)
        } else {
            None
        };

        let t0 = std::time::Instant::now();
        let err = client
            .seal_for_recovery_with_timeout(StreamId(7), Duration::from_millis(90))
            .await
            .expect_err("recovery must fail boundedly when EN stalls");
        let elapsed = t0.elapsed();
        assert!(
            matches!(err, StorageError::Network { .. }),
            "stall_en_slot={stall_en_slot}: expected Network timeout, got {err:?}"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "stall_en_slot={stall_en_slot}: recovery exceeded 90ms budget (took {elapsed:?})"
        );
        assert_eq!(
            sm_seals.load(Ordering::SeqCst),
            1,
            "must not issue a second epoch seal"
        );
        assert_eq!(
            sm_query_offsets.load(Ordering::SeqCst),
            0,
            "must never fall back to an SM offset estimate"
        );

        drop(held_slot);
        en2_srv.abort();
        sm_srv.abort();
    }
}

/// Finding #8 regression: `seal_for_recovery` caps the final primary tail query
/// at `remaining.min(self.request_timeout)` so a silent EN cannot stall for the
/// entire 15s recovery budget when `request_timeout` is shorter.
#[tokio::test]
async fn seal_for_recovery_caps_tail_query_at_request_timeout() {
    use common::types::{ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let (en_got_query_tx, mut en_got_query_rx) = tokio::sync::oneshot::channel();
    let en_got_query_tx = Arc::new(parking_lot::Mutex::new(Some(en_got_query_tx)));
    let en2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en2_addr = en2_listener.local_addr().unwrap().to_string();
    let en_tx_srv = Arc::clone(&en_got_query_tx);
    let en2_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = en2_listener.accept().await {
            let tx = Arc::clone(&en_tx_srv);
            tokio::spawn(async move {
                let (rh, _wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                if let Some(Ok(req)) = reader.next().await
                    && matches!(
                        req.variable_header,
                        VariableHeader::QueryOffset {
                            require_active_primary: true,
                            ..
                        }
                    )
                    && let Some(sender) = tx.lock().take()
                {
                    let _ = sender.send(());
                }
                std::future::pending::<()>().await;
            });
        }
    });

    let sealed = Arc::new(AtomicBool::new(false));
    let sm_seals = Arc::new(AtomicUsize::new(0));
    let sm_query_offsets = Arc::new(AtomicUsize::new(0));
    let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = sm_listener.local_addr().unwrap().to_string();
    let sealed_srv = Arc::clone(&sealed);
    let seals_srv = Arc::clone(&sm_seals);
    let qo_srv = Arc::clone(&sm_query_offsets);
    let en2_sm = en2_addr.clone();
    let sm_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = sm_listener.accept().await {
            let sealed = Arc::clone(&sealed_srv);
            let seals = Arc::clone(&seals_srv);
            let qo = Arc::clone(&qo_srv);
            let pri = en2_sm.clone();
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let resp = match req.variable_header {
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            ..
                        } => {
                            let (ep, eid) = if sealed.load(Ordering::SeqCst) {
                                (Epoch(2), 2)
                            } else {
                                (Epoch(1), 1)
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
                                            node_addr: pri.clone(),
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
                            sealed.store(true, Ordering::SeqCst);
                            Frame::new(
                                VariableHeader::SealStreamManagerResp {
                                    request_id,
                                    stream_id,
                                    new_epoch: Epoch(2),
                                    offset: Offset(10),
                                    primary_addr: Bytes::from(pri.clone()),
                                },
                                None,
                            )
                        }
                        VariableHeader::QueryOffset { .. } => {
                            qo.fetch_add(1, Ordering::SeqCst);
                            break;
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

    // Long recovery budget (10s) + short request_timeout (60ms): shorter timeout wins.
    let client =
        crate::ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_millis(60));
    let t0 = std::time::Instant::now();
    let err = client
        .seal_for_recovery_with_timeout(StreamId(7), Duration::from_secs(10))
        .await
        .expect_err("tail query must time out at request_timeout, not 10s recovery wait");
    let elapsed = t0.elapsed();
    assert!(
        matches!(err, StorageError::Network { .. }),
        "expected Network timeout, got {err:?}"
    );
    assert!(
        en_got_query_rx.try_recv().is_ok(),
        "EN must have received QueryOffset(require_active_primary=true)"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "short 60ms request_timeout must win over 10s recovery budget (took {elapsed:?})"
    );
    assert_eq!(sm_seals.load(Ordering::SeqCst), 1);
    assert_eq!(sm_query_offsets.load(Ordering::SeqCst), 0);

    en2_srv.abort();
    sm_srv.abort();
}

/// Finding #9 regression: `lookup_timestamp` mutable-extent SM fallback must
/// neither overwrite a concurrently installed newer epoch (Epoch 3) with a
/// delayed older SM response (Epoch 2) nor evict Epoch 3 when an in-flight
/// Epoch-2 EN lookup fails.
#[tokio::test]
async fn lookup_timestamp_fallback_preserves_concurrent_newer_route() {
    use common::types::{ErrorCode, ExtentInfo, ExtentState, Offset, ReplicaDetail};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    let epoch3_route = crate::cluster::StreamRoute {
        epoch: Epoch(3),
        primary_addr: "127.0.0.1:39999".to_string(),
    };

    // Case A: Epoch 3 is installed before a delayed Epoch-2 SM response arrives.
    {
        let en2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let en2_addr = en2_listener.local_addr().unwrap().to_string();
        let en2_srv = tokio::spawn(async move {
            while let Ok((sock, _)) = en2_listener.accept().await {
                tokio::spawn(async move {
                    let (rh, wh) = sock.into_split();
                    let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                    let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                    while let Some(Ok(req)) = reader.next().await {
                        if let VariableHeader::LookupTimestamp {
                            request_id,
                            stream_id,
                            ..
                        } = req.variable_header
                        {
                            let resp = Frame::new(
                                VariableHeader::LookupTimestampResp {
                                    request_id,
                                    stream_id,
                                    offset: Offset(20),
                                    matched_timestamp_ms: Some(2000),
                                    need_sm_fallback: false,
                                },
                                None,
                            );
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        });

        let (sm_entered_tx, sm_entered_rx) = tokio::sync::oneshot::channel();
        let (sm_release_tx, sm_release_rx) = tokio::sync::oneshot::channel();
        let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sm_addr = sm_listener.local_addr().unwrap().to_string();
        let en2_sm = en2_addr.clone();
        let sm_srv = tokio::spawn(async move {
            let (sock, _) = sm_listener.accept().await.unwrap();
            let (rh, wh) = sock.into_split();
            let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
            let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
            if let Some(Ok(req)) = reader.next().await
                && let VariableHeader::SeekTimestamp {
                    request_id,
                    stream_id,
                    timestamp_ms,
                } = req.variable_header
            {
                let _ = sm_entered_tx.send(());
                let _ = sm_release_rx.await;
                let resp = Frame::new(
                    VariableHeader::SeekTimestampResp {
                        request_id,
                        stream_id,
                        timestamp_ms,
                        trim_offset: 0,
                        exact_match: None,
                        extents: vec![ExtentInfo {
                            extent_id: 2,
                            start_offset: 0,
                            end_offset: 20,
                            state: ExtentState::Mutable,
                            epoch: Epoch(2),
                            replicas: vec![ReplicaDetail {
                                node_addr: en2_sm,
                                role: 0,
                                is_alive: true,
                            }],
                            s3_key: None,
                            first_timestamp_ms: 1000,
                            max_timestamp_ms: 2000,
                        }],
                    },
                    None,
                );
                let _ = writer.send(resp).await;
            }
        });

        let client = Arc::new(
            crate::ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_secs(1)),
        );
        let c_task = Arc::clone(&client);
        let lookup = tokio::spawn(async move { c_task.lookup_timestamp(StreamId(12), 2000).await });

        sm_entered_rx.await.unwrap();
        client
            .routes
            .lock()
            .await
            .insert(StreamId(12), epoch3_route.clone());
        let _ = sm_release_tx.send(());

        let res = lookup.await.unwrap().unwrap();
        assert_eq!(res.offset, Offset(20));
        let cached = client
            .routes
            .lock()
            .await
            .get(&StreamId(12))
            .cloned()
            .unwrap();
        assert_eq!(
            (cached.epoch, cached.primary_addr.as_str()),
            (epoch3_route.epoch, epoch3_route.primary_addr.as_str()),
            "delayed Epoch-2 SM SeekTimestamp reply must not overwrite Epoch-3 route"
        );

        en2_srv.abort();
        sm_srv.abort();
    }

    // Case B: Epoch 3 is installed while the Epoch-2 EN lookup is in flight and
    // fails with NotPrimary; Epoch 3 must survive eviction.
    {
        let (en_entered_tx, en_entered_rx) = tokio::sync::oneshot::channel();
        let (en_release_tx, en_release_rx) = tokio::sync::oneshot::channel();
        let en2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let en2_addr = en2_listener.local_addr().unwrap().to_string();
        let en2_srv = tokio::spawn(async move {
            let (sock, _) = en2_listener.accept().await.unwrap();
            let (rh, wh) = sock.into_split();
            let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
            let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
            if let Some(Ok(req)) = reader.next().await {
                let _ = en_entered_tx.send(());
                let _ = en_release_rx.await;
                let resp = Frame::error_from_request(
                    &req,
                    ErrorCode::NotPrimary,
                    "epoch 2 superseded",
                    ExtentId(0),
                );
                let _ = writer.send(resp).await;
            }
        });

        let sm_calls = Arc::new(AtomicUsize::new(0));
        let sm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sm_addr = sm_listener.local_addr().unwrap().to_string();
        let sm_calls_srv = Arc::clone(&sm_calls);
        let en2_sm = en2_addr.clone();
        let sm_srv = tokio::spawn(async move {
            while let Ok((sock, _)) = sm_listener.accept().await {
                let calls = Arc::clone(&sm_calls_srv);
                let pri = en2_sm.clone();
                tokio::spawn(async move {
                    let (rh, wh) = sock.into_split();
                    let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                    let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                    while let Some(Ok(req)) = reader.next().await {
                        if let VariableHeader::SeekTimestamp {
                            request_id,
                            stream_id,
                            timestamp_ms,
                        } = req.variable_header
                        {
                            let n = calls.fetch_add(1, Ordering::SeqCst);
                            let resp = if n == 0 {
                                Frame::new(
                                    VariableHeader::SeekTimestampResp {
                                        request_id,
                                        stream_id,
                                        timestamp_ms,
                                        trim_offset: 0,
                                        exact_match: None,
                                        extents: vec![ExtentInfo {
                                            extent_id: 2,
                                            start_offset: 0,
                                            end_offset: 20,
                                            state: ExtentState::Mutable,
                                            epoch: Epoch(2),
                                            replicas: vec![ReplicaDetail {
                                                node_addr: pri.clone(),
                                                role: 0,
                                                is_alive: true,
                                            }],
                                            s3_key: None,
                                            first_timestamp_ms: 1000,
                                            max_timestamp_ms: 2000,
                                        }],
                                    },
                                    None,
                                )
                            } else {
                                Frame::new(
                                    VariableHeader::SeekTimestampResp {
                                        request_id,
                                        stream_id,
                                        timestamp_ms,
                                        trim_offset: 0,
                                        exact_match: Some((Offset(30), Some(3000))),
                                        extents: Vec::new(),
                                    },
                                    None,
                                )
                            };
                            if writer.send(resp).await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        });

        let client = Arc::new(
            crate::ClusterClient::new(vec![sm_addr]).with_request_timeout(Duration::from_secs(1)),
        );
        let c_task = Arc::clone(&client);
        let lookup = tokio::spawn(async move { c_task.lookup_timestamp(StreamId(13), 2000).await });

        en_entered_rx.await.unwrap();
        client
            .routes
            .lock()
            .await
            .insert(StreamId(13), epoch3_route.clone());
        let _ = en_release_tx.send(());

        let res = lookup.await.unwrap().unwrap();
        assert_eq!(res.offset, Offset(30));
        let cached = client
            .routes
            .lock()
            .await
            .get(&StreamId(13))
            .cloned()
            .unwrap();
        assert_eq!(
            (cached.epoch, cached.primary_addr.as_str()),
            (epoch3_route.epoch, epoch3_route.primary_addr.as_str()),
            "Epoch-2 EN failure must not evict concurrently installed Epoch-3 route"
        );

        en2_srv.abort();
        sm_srv.abort();
    }
}
