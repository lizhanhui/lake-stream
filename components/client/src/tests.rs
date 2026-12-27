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

/// Regression: `ClusterClient::create_stream` must invalidate and rotate past a
/// timed-out StreamManager connection instead of failing on the first attempt,
/// while still propagating `StreamAlreadyExists` immediately without retrying.
#[tokio::test]
async fn cluster_client_create_stream_rotates_past_timed_out_sm_peer() {
    use common::types::{ErrorCode, ExtentPolicy, StorageClass, TimestampType};
    use futures_util::{SinkExt, StreamExt};
    use rpc::frame::VariableHeader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite};

    // SM1 accepts TCP and blackholes all frames (triggers RPC request timeout).
    let blackhole_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blackhole_addr = blackhole_listener.local_addr().unwrap().to_string();
    let blackhole_srv = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = blackhole_listener.accept().await {
            held.push(sock);
        }
    });

    // SM2 responds with CreateStreamResp(7) on the first CreateStream and
    // StreamAlreadyExists on subsequent CreateStream requests.
    let healthy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy_addr = healthy_listener.local_addr().unwrap().to_string();
    let healthy_hits = Arc::new(AtomicUsize::new(0));
    let healthy_hits_srv = Arc::clone(&healthy_hits);
    let healthy_srv = tokio::spawn(async move {
        while let Ok((sock, _)) = healthy_listener.accept().await {
            let hits = Arc::clone(&healthy_hits_srv);
            tokio::spawn(async move {
                let (rh, wh) = sock.into_split();
                let mut reader = FramedRead::new(rh, rpc::codec::FrameCodec);
                let mut writer = FramedWrite::new(wh, rpc::codec::FrameCodec);
                while let Some(Ok(req)) = reader.next().await {
                    let n = hits.fetch_add(1, Ordering::SeqCst);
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

    let client = crate::ClusterClient::new(vec![blackhole_addr, healthy_addr])
        .with_request_timeout(Duration::from_millis(80));

    let sid = client
        .create_stream(
            "s-rot",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream must fail over past timed-out SM1 to SM2");
    assert_eq!(sid, StreamId(7));
    assert_eq!(healthy_hits.load(Ordering::SeqCst), 1);

    let dup_err = client
        .create_stream(
            "s-rot",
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
    assert_eq!(
        healthy_hits.load(Ordering::SeqCst),
        2,
        "StreamAlreadyExists must not trigger extra retries"
    );

    blackhole_srv.abort();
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
