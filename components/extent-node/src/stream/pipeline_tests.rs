use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, ExtentPolicy, Offset, ROLE_PRIMARY, StorageClass,
    StreamConfig, StreamId, TimestampType,
};
use rpc::frame::{Frame, VariableHeader};
use server::handler::RequestHandler;
use tokio::sync::mpsc;

use crate::store::{AppendJob, ExtentNodeStore, StreamJob, StreamOps};

async fn register_standalone_primary(store: &ExtentNodeStore, sid: StreamId) {
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id: sid,
                replication_factor: 1,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
                timestamp_type: TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    scale_factor: 2,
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
    let resp = store.handle_frame(reg, None).await.expect("register resp");
    assert!(!resp.is_error_response(), "register failed: {resp:?}");
}

fn make_append_frame(req_id: u32, sid: StreamId, payload: &'static [u8]) -> Frame {
    Frame::new(
        VariableHeader::Append {
            request_id: req_id,
            stream_id: sid,
            epoch: Epoch(1),
            offset_span: 1,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(payload)),
    )
}

async fn wait_in_flight_zero(stream: &crate::stream::Stream) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while stream.in_flight().load(Ordering::Acquire) != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "stream in_flight remained stuck at {}",
            stream.in_flight().load(Ordering::Acquire)
        );
        tokio::task::yield_now().await;
    }
}

/// PL-001 (with recovery store): panic inside `LeaderGuard::with_state_mut`
/// while a follower has already incremented `in_flight` and pushed a
/// `StreamJob::Append` must hand off leadership to the real drainer so the
/// queued append commits and subsequent appends succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pl001_leader_guard_panic_recovers_via_real_drainer() {
    let store = Arc::new(ExtentNodeStore::new());
    store.bind_self_arc();
    let sid = StreamId(9101);
    register_standalone_primary(&store, sid).await;

    let stream = store.streams.pin().get(&sid).cloned().unwrap();
    let (resp_tx, mut resp_rx) = mpsc::channel(4);

    let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let mut leader = stream.try_acquire_leader(1).expect("stream idle");
        // Follower arrives while leader is active, increments in_flight, pushes AppendJob.
        assert!(stream.try_acquire_leader(1).is_err());
        stream
            .job_tx()
            .send(StreamJob::Append(AppendJob {
                request_id: 42,
                stream_id: sid,
                epoch: Epoch(1),
                writer_token: 0,
                entry_count: 0,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
                sequences: Vec::new(),
                payload: Bytes::from_static(b"follower-during-panic"),
                response_tx: Some(resp_tx.clone()),
                received_at: None,
            }))
            .unwrap();

        leader.with_state_mut(|_state| {
            panic!("simulated panic inside LeaderGuard::with_state_mut");
        });
    }));
    assert!(panicked.is_err());

    // Queued follower append must be committed by the recovery drainer.
    let follower_ack = tokio::time::timeout(Duration::from_secs(2), resp_rx.recv())
        .await
        .expect("follower must receive ack")
        .expect("channel open");
    assert!(
        !follower_ack.is_error_response(),
        "expected successful AppendAck from real recovery drainer, got: {follower_ack:?}"
    );
    wait_in_flight_zero(&stream).await;

    // A subsequent normal append must complete cleanly.
    let next = store
        .handle_frame(make_append_frame(43, sid, b"after-panic"), None)
        .await
        .expect("next append resp");
    assert!(!next.is_error_response(), "next append failed: {next:?}");
    assert_eq!(stream.max_offset(), Offset(2));
}

/// PL-001 (fallback without recovery store): panic inside
/// `LeaderGuard::with_state_mut` with a queued follower must still drain
/// `in_flight` to 0, send an explicit error frame, and leave the stream usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pl001_leader_guard_panic_fallback_fails_queued_explicitly_and_unwedges() {
    let store = ExtentNodeStore::new(); // deliberately unbound (no `bind_self_arc`)
    let sid = StreamId(9102);
    register_standalone_primary(&store, sid).await;

    let stream = store.streams.pin().get(&sid).cloned().unwrap();
    let (resp_tx, mut resp_rx) = mpsc::channel(4);

    let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let mut leader = stream.try_acquire_leader(1).expect("stream idle");
        assert!(stream.try_acquire_leader(1).is_err());
        stream
            .job_tx()
            .send(StreamJob::Append(AppendJob {
                request_id: 50,
                stream_id: sid,
                epoch: Epoch(1),
                writer_token: 0,
                entry_count: 0,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
                sequences: Vec::new(),
                payload: Bytes::from_static(b"follower-fallback"),
                response_tx: Some(resp_tx.clone()),
                received_at: None,
            }))
            .unwrap();
        leader.with_state_mut(|_| panic!("simulated panic without recovery store"));
    }));
    assert!(panicked.is_err());

    let err_frame = tokio::time::timeout(Duration::from_secs(2), resp_rx.recv())
        .await
        .expect("follower must receive explicit error frame, not silence")
        .expect("channel open");
    assert!(err_frame.is_error_response());
    assert_eq!(err_frame.error_code(), ErrorCode::InternalError as u16);
    wait_in_flight_zero(&stream).await;

    let next = store
        .handle_frame(make_append_frame(51, sid, b"after-fallback"), None)
        .await
        .expect("next append resp");
    assert!(!next.is_error_response(), "next append failed: {next:?}");
    assert_eq!(stream.max_offset(), Offset(1));
}

/// PL-002 (admin op): dropping `OwnedLeaderGuard` while `admin_tx` holds a
/// queued `StreamOps` must NEVER panic the waiting `submit_stream_op_inline`
/// (executing it via real recovery when store is bound, or returning `None` /
/// error frame cleanly when unbound) and subsequent appends must commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pl002_owned_leader_guard_drop_with_queued_admin_op_never_panics() {
    // Part A: unbound store (fallback path) — `submit_stream_op_inline` returns `None`,
    // never panicking on a closed oneshot.
    {
        let store = Arc::new(ExtentNodeStore::new()); // unbound
        let sid = StreamId(9201);
        register_standalone_primary(&store, sid).await;
        let stream = store.streams.pin().get(&sid).cloned().unwrap();

        let owned = stream.try_acquire_leader(1).expect("idle").into_owned();
        let store_c = Arc::clone(&store);
        let stream_c = Arc::clone(&stream);
        let admin_task = tokio::spawn(async move {
            store_c
                .submit_stream_op_inline(
                    &stream_c,
                    |state| {
                        stream_c.evict_expired_flushed_extents_with_state(state, Duration::ZERO)
                    },
                    |reply| StreamOps::EvictExpiredFlushed {
                        ttl: Duration::ZERO,
                        reply,
                    },
                )
                .await
        });
        while stream.in_flight().load(Ordering::Acquire) < 2 {
            tokio::task::yield_now().await;
        }
        drop(owned);

        let res = tokio::time::timeout(Duration::from_secs(2), admin_task)
            .await
            .expect("admin waiter must not hang")
            .expect("admin waiter must not panic");
        assert!(
            res.is_none(),
            "unbound fallback must cleanly return None instead of panicking"
        );
        wait_in_flight_zero(&stream).await;

        let next = store
            .handle_frame(make_append_frame(61, sid, b"after-admin-drop"), None)
            .await
            .expect("append resp");
        assert!(!next.is_error_response());
        assert_eq!(stream.max_offset(), Offset(1));
    }

    // Part B: bound store (production path) — recovery drainer executes the queued
    // admin op normally and subsequent appends commit.
    {
        let store = Arc::new(ExtentNodeStore::new());
        store.bind_self_arc();
        let sid = StreamId(9202);
        register_standalone_primary(&store, sid).await;
        let stream = store.streams.pin().get(&sid).cloned().unwrap();

        let owned = stream.try_acquire_leader(1).expect("idle").into_owned();
        let store_c = Arc::clone(&store);
        let stream_c = Arc::clone(&stream);
        let admin_task = tokio::spawn(async move {
            store_c
                .submit_stream_op_inline(
                    &stream_c,
                    |state| {
                        stream_c.evict_expired_flushed_extents_with_state(state, Duration::ZERO)
                    },
                    |reply| StreamOps::EvictExpiredFlushed {
                        ttl: Duration::ZERO,
                        reply,
                    },
                )
                .await
        });
        while stream.in_flight().load(Ordering::Acquire) < 2 {
            tokio::task::yield_now().await;
        }
        drop(owned);

        let res = tokio::time::timeout(Duration::from_secs(2), admin_task)
            .await
            .expect("admin waiter must complete")
            .expect("admin waiter must not panic");
        assert_eq!(res, Some(0));
        wait_in_flight_zero(&stream).await;

        let next = store
            .handle_frame(make_append_frame(62, sid, b"after-bound-admin-drop"), None)
            .await
            .expect("append resp");
        assert!(!next.is_error_response());
        assert_eq!(stream.max_offset(), Offset(1));
    }
}

/// PL-002 (`AppendJob` with `response_tx`): dropping `OwnedLeaderGuard` while
/// `job_tx` holds a queued `AppendJob` must deliver an explicit error frame
/// (unbound fallback) or commit and ACK it (bound recovery store), never silence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pl002_owned_leader_guard_drop_with_queued_append_replies_explicitly() {
    // Fallback path: explicit InternalError AppendAck frame.
    {
        let store = ExtentNodeStore::new();
        let sid = StreamId(9301);
        register_standalone_primary(&store, sid).await;
        let stream = store.streams.pin().get(&sid).cloned().unwrap();

        let owned = stream.try_acquire_leader(1).expect("idle").into_owned();
        let (resp_tx, mut resp_rx) = mpsc::channel(4);
        assert!(stream.try_acquire_leader(1).is_err());
        stream
            .job_tx()
            .send(StreamJob::Append(AppendJob {
                request_id: 77,
                stream_id: sid,
                epoch: Epoch(1),
                writer_token: 0,
                entry_count: 0,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
                sequences: Vec::new(),
                payload: Bytes::from_static(b"queued-append"),
                response_tx: Some(resp_tx.clone()),
                received_at: None,
            }))
            .unwrap();

        drop(owned);

        let frame = tokio::time::timeout(Duration::from_secs(2), resp_rx.recv())
            .await
            .expect("sender must receive explicit error frame")
            .expect("channel open");
        assert!(frame.is_error_response());
        assert_eq!(frame.request_id(), 77);
        assert_eq!(frame.error_code(), ErrorCode::InternalError as u16);
        wait_in_flight_zero(&stream).await;
    }

    // Bound production path: recovery drainer commits and sends success AppendAck.
    {
        let store = Arc::new(ExtentNodeStore::new());
        store.bind_self_arc();
        let sid = StreamId(9302);
        register_standalone_primary(&store, sid).await;
        let stream = store.streams.pin().get(&sid).cloned().unwrap();

        let owned = stream.try_acquire_leader(1).expect("idle").into_owned();
        let (resp_tx, mut resp_rx) = mpsc::channel(4);
        assert!(stream.try_acquire_leader(1).is_err());
        stream
            .job_tx()
            .send(StreamJob::Append(AppendJob {
                request_id: 78,
                stream_id: sid,
                epoch: Epoch(1),
                writer_token: 0,
                entry_count: 0,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
                sequences: Vec::new(),
                payload: Bytes::from_static(b"queued-append-bound"),
                response_tx: Some(resp_tx.clone()),
                received_at: None,
            }))
            .unwrap();

        drop(owned);

        let frame = tokio::time::timeout(Duration::from_secs(2), resp_rx.recv())
            .await
            .expect("sender must receive ack from recovery drainer")
            .expect("channel open");
        assert!(!frame.is_error_response(), "unexpected error: {frame:?}");
        assert_eq!(frame.request_id(), 78);
        wait_in_flight_zero(&stream).await;
        assert_eq!(stream.max_offset(), Offset(1));
    }
}

/// The `in_flight` token must serialize `UnsafeCell<StreamWriterState>` borrows
/// across threads; a non-atomic `epoch` mutation catches any data race under Miri.
#[test]
fn stream_writer_cell_serializes_concurrent_standalone_borrows() {
    let cell = Arc::new(super::StreamWriterCell::new());
    let mut handles = Vec::new();
    for _ in 0..4 {
        let cell = Arc::clone(&cell);
        handles.push(std::thread::spawn(move || {
            for _ in 0..100 {
                cell.with_standalone_mut(|state| {
                    let prev = state.epoch.0;
                    state.epoch.0 = prev + 1;
                    std::hint::spin_loop();
                });
            }
        }));
    }
    for handle in handles {
        handle.join().expect("writer cell borrow panicked");
    }
    assert_eq!(cell.with_standalone_mut(|state| state.epoch.0), 400);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "re-entrant or concurrent mutable borrow detected")]
fn stream_writer_cell_detects_reentrant_borrow() {
    let cell = super::StreamWriterCell::new();
    cell.with_standalone_mut(|_| {
        // SAFETY: intentional re-entrant borrow to verify the debug guard triggers.
        unsafe { cell.with_state_mut_unchecked(|_| {}) };
    });
}
