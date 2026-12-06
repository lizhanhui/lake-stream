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

/// CARBON-014: When concurrent `append()` calls are coalesced by `writer_task`
/// into `PendingWaiter::Coalesced` and subsequently time out on an unresponsive
/// server, `inner.pending` must be cleaned up instead of leaking entries forever.
#[tokio::test]
async fn carbon_014_coalesced_append_timeout_cleans_pending_map() {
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
        StreamClient::connect_with_timeouts(
            &addr,
            Duration::from_secs(2),
            Duration::from_millis(120),
        )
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
        "CARBON-014: inner.pending must have 0 leaked entries after coalesced append timeouts"
    );

    blackhole.abort();
}

/// Regression test for the stale-socket EOF-before-send race:
/// When the remote server closes the TCP connection while no request is in
/// flight (`reader_task` exits on EOF), a subsequent `send_request()` must
/// fail immediately with `StorageError::Network` instead of stalling for
/// the full `request_timeout`.
#[tokio::test]
async fn send_request_fails_fast_after_peer_eof_without_waiting_for_timeout() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let accept_task = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        // Immediately close server side cleanly (TCP FIN) with no in-flight requests.
        drop(sock);
    });

    let client =
        StreamClient::connect_with_timeouts(&addr, Duration::from_secs(2), Duration::from_secs(5))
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
async fn send_request_fails_fast_when_peer_drops_concurrently() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(sock);
    });

    let client =
        StreamClient::connect_with_timeouts(&addr, Duration::from_secs(2), Duration::from_secs(5))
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
