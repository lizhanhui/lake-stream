use super::*;
use bytes::Bytes;
use common::types::{Epoch, Offset, StorageClass};
use parking_lot::Mutex;

struct MockUploader {
    uploaded_keys: Mutex<Vec<String>>,
    delay: Duration,
    fail_always: bool,
}

impl S3Uploader for MockUploader {
    fn bucket(&self) -> &str {
        "mock-bucket"
    }

    fn namespace(&self) -> &str {
        "mock-ns"
    }

    fn compression(&self) -> Compression {
        Compression::None
    }

    async fn exists(&self, _key: &str) -> bool {
        false
    }

    async fn upload(&self, key: &str, _data: Bytes) -> Result<(), String> {
        if !self.delay.is_zero() {
            sleep(self.delay).await;
        }
        if self.fail_always {
            return Err("mock s3 unavailable".to_string());
        }
        self.uploaded_keys.lock().push(key.to_string());
        Ok(())
    }
}

fn setup_store_with_sealed_extent(
    stream_id: StreamId,
    extent_id: ExtentId,
) -> (Arc<ExtentNodeStore>, mpsc::Receiver<ExtentUpdate>) {
    let mut store = ExtentNodeStore::new();
    let (update_tx, update_rx) = mpsc::channel(16);
    store.set_update_tx(update_tx);
    let store = Arc::new(store);

    let stream = crate::stream::Stream::new(stream_id);
    stream.set_storage_class(StorageClass::S3);
    stream.register_extent_simple(extent_id, Offset(0), 1024, Epoch(0));
    stream
        .append(extent_id, Bytes::from_static(b"hello"))
        .unwrap();
    stream.seal(extent_id, Some(1));
    store.streams.pin().insert(stream_id, Arc::new(stream));

    (store, update_rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_drains_in_flight_and_queued_flushes() {
    let (store, mut update_rx) = setup_store_with_sealed_extent(StreamId(1), ExtentId(1));
    // Add a second sealed extent on the same stream.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&StreamId(1)).unwrap();
        stream.register_extent_simple(ExtentId(2), Offset(1), 1024, Epoch(0));
        stream
            .append(ExtentId(2), Bytes::from_static(b"world"))
            .unwrap();
        stream.seal(ExtentId(2), Some(2));
    }

    let uploader = Arc::new(MockUploader {
        uploaded_keys: Mutex::new(Vec::new()),
        delay: Duration::from_millis(40),
        fail_always: false,
    });

    let (flush_tx, flush_rx) = mpsc::channel(16);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    // Enqueue both requests before signaling shutdown.
    flush_tx
        .send(FlushRequest {
            stream_id: StreamId(1),
            extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 1,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .await
        .unwrap();
    flush_tx
        .send(FlushRequest {
            stream_id: StreamId(1),
            extent_id: ExtentId(2),
            start_offset: 1,
            end_offset: 2,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .await
        .unwrap();

    let handle = tokio::spawn(run_with_uploader(
        Arc::clone(&uploader),
        Arc::clone(&store),
        flush_rx,
        shutdown_rx,
        Duration::from_secs(5),
        1,
    ));

    // Let the first upload start, then trigger graceful shutdown mid-upload.
    sleep(Duration::from_millis(10)).await;
    let _ = shutdown_tx.send(None);
    handle.await.unwrap();

    let keys = uploader.uploaded_keys.lock().clone();
    assert_eq!(
        keys,
        vec![
            "mock-ns/data/1/0_1.dat".to_string(),
            "mock-ns/data/1/1_2.dat".to_string()
        ]
    );

    // Both ExtentUpdate::Flushed notifications should have been emitted.
    let mut flushed_ids = Vec::new();
    while let Ok(ExtentUpdate::Flushed { extent_id, .. }) = update_rx.try_recv() {
        flushed_ids.push(extent_id);
    }
    assert_eq!(flushed_ids, vec![ExtentId(1), ExtentId(2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_respects_grace_timeout_when_s3_fails() {
    let (store, _update_rx) = setup_store_with_sealed_extent(StreamId(7), ExtentId(1));
    let uploader = Arc::new(MockUploader {
        uploaded_keys: Mutex::new(Vec::new()),
        delay: Duration::from_millis(20),
        fail_always: true,
    });

    let (flush_tx, flush_rx) = mpsc::channel(16);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    flush_tx
        .send(FlushRequest {
            stream_id: StreamId(7),
            extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 1,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .await
        .unwrap();

    let handle = tokio::spawn(run_with_uploader(
        Arc::clone(&uploader),
        Arc::clone(&store),
        flush_rx,
        shutdown_rx,
        Duration::from_millis(150),
        4,
    ));

    sleep(Duration::from_millis(10)).await;
    let start = Instant::now();
    let _ = shutdown_tx.send(None);
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("flusher must exit within shutdown grace timeout")
        .unwrap();

    assert!(
        start.elapsed() < Duration::from_secs(1),
        "flusher should respect 150ms grace timeout, took {:?}",
        start.elapsed()
    );
    assert!(uploader.uploaded_keys.lock().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_flushes_run_in_parallel() {
    let mut store = ExtentNodeStore::new();
    let (update_tx, mut update_rx) = mpsc::channel(16);
    store.set_update_tx(update_tx);
    let store = Arc::new(store);

    let (flush_tx, flush_rx) = mpsc::channel(16);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    for s in 1..=4u32 {
        let stream = crate::stream::Stream::new(StreamId(s));
        stream.set_storage_class(StorageClass::S3);
        stream.register_extent_simple(ExtentId(1), Offset(0), 1024, Epoch(0));
        stream
            .append(ExtentId(1), Bytes::from_static(b"data"))
            .unwrap();
        stream.seal(ExtentId(1), Some(1));
        store.streams.pin().insert(StreamId(s), Arc::new(stream));
        flush_tx
            .send(FlushRequest {
                stream_id: StreamId(s),
                extent_id: ExtentId(1),
                start_offset: 0,
                end_offset: 1,
                epoch: Epoch(0),
                check_exists_before_put: false,
            })
            .await
            .unwrap();
    }

    let uploader = Arc::new(MockUploader {
        uploaded_keys: Mutex::new(Vec::new()),
        delay: Duration::from_millis(80),
        fail_always: false,
    });

    let start = Instant::now();
    let handle = tokio::spawn(run_with_uploader(
        Arc::clone(&uploader),
        Arc::clone(&store),
        flush_rx,
        shutdown_rx,
        Duration::from_secs(5),
        4,
    ));

    // Wait for all 4 flushed updates.
    for _ in 0..4 {
        tokio::time::timeout(Duration::from_secs(2), update_rx.recv())
            .await
            .expect("timed out waiting for concurrent flush")
            .expect("update channel closed");
    }
    let elapsed = start.elapsed();
    let _ = shutdown_tx.send(None);
    handle.await.unwrap();

    assert_eq!(uploader.uploaded_keys.lock().len(), 4);
    // Sequential would take >= 320ms; 4-way parallel completes in ~80-120ms.
    assert!(
        elapsed < Duration::from_millis(240),
        "4 concurrent 80ms flushes should overlap, took {elapsed:?}"
    );
}

/// CARBON-008 regression: a hung S3 uploader times out the attempt and retries to completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hung_uploader_times_out_attempt_and_retries_to_success() {
    use std::sync::atomic::{AtomicU32, Ordering};

    struct HungThenOkUploader {
        calls: AtomicU32,
        uploaded_keys: Mutex<Vec<String>>,
        attempt_timeout: Duration,
    }

    impl S3Uploader for HungThenOkUploader {
        fn bucket(&self) -> &str {
            "mock-bucket"
        }
        fn namespace(&self) -> &str {
            "mock-ns"
        }
        fn compression(&self) -> Compression {
            Compression::None
        }
        fn attempt_timeout(&self) -> Duration {
            self.attempt_timeout
        }
        async fn exists(&self, _key: &str) -> bool {
            false
        }
        async fn upload(&self, key: &str, _data: Bytes) -> Result<(), String> {
            let n = self.calls.fetch_add(1, Ordering::AcqRel) + 1;
            if n == 1 {
                // Simulate a blackholed S3 TCP connection that never responds.
                sleep(Duration::from_secs(30)).await;
            }
            self.uploaded_keys.lock().push(key.to_string());
            Ok(())
        }
    }

    let (store, mut update_rx) = setup_store_with_sealed_extent(StreamId(88), ExtentId(1));
    let uploader = Arc::new(HungThenOkUploader {
        calls: AtomicU32::new(0),
        uploaded_keys: Mutex::new(Vec::new()),
        attempt_timeout: Duration::from_millis(80),
    });

    let (flush_tx, flush_rx) = mpsc::channel(4);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    flush_tx
        .send(FlushRequest {
            stream_id: StreamId(88),
            extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 1,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .await
        .unwrap();

    let handle = tokio::spawn(run_with_uploader(
        Arc::clone(&uploader),
        Arc::clone(&store),
        flush_rx,
        shutdown_rx,
        Duration::from_secs(5),
        1,
    ));

    let upd = tokio::time::timeout(Duration::from_secs(3), update_rx.recv())
        .await
        .expect("flusher must time out hung attempt 1 and succeed on retry")
        .expect("update channel open");
    assert!(matches!(
        upd,
        ExtentUpdate::Flushed {
            stream_id: StreamId(88),
            extent_id: ExtentId(1),
            ..
        }
    ));
    assert_eq!(uploader.calls.load(Ordering::Acquire), 2);
    assert_eq!(
        store.metrics.s3_flushes_err_total.load(Ordering::Relaxed),
        1
    );
    assert_eq!(store.metrics.s3_flushes_ok_total.load(Ordering::Relaxed), 1);

    let _ = shutdown_tx.send(None);
    handle.await.unwrap();
}

/// CARBON-016: Repeated `FlushRequest`s for a lagging partial replica
/// (`actual_end_offset < req.end_offset`) must upload the partial S3 object
/// at most once instead of re-encoding and re-PUTting on every SM scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_dr_upload_deduplicated_across_repeated_flush_requests() {
    let (store, mut update_rx) = setup_store_with_sealed_extent(StreamId(91), ExtentId(1));
    let uploader = Arc::new(MockUploader {
        uploaded_keys: Mutex::new(Vec::new()),
        delay: Duration::from_millis(5),
        fail_always: false,
    });

    let (flush_tx, flush_rx) = mpsc::channel(8);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let handle = tokio::spawn(run_with_uploader(
        Arc::clone(&uploader),
        Arc::clone(&store),
        flush_rx,
        shutdown_rx,
        Duration::from_secs(5),
        1,
    ));

    // Send 3 repeated FlushRequests requesting canonical end_offset = 5,
    // while this lagging replica only holds [0, 1).
    for _ in 0..3 {
        flush_tx
            .send(FlushRequest {
                stream_id: StreamId(91),
                extent_id: ExtentId(1),
                start_offset: 0,
                end_offset: 5,
                epoch: Epoch(0),
                check_exists_before_put: false,
            })
            .await
            .unwrap();
        sleep(Duration::from_millis(40)).await;
    }

    let _ = shutdown_tx.send(None);
    handle.await.unwrap();

    let keys = uploader.uploaded_keys.lock().clone();
    assert_eq!(
        keys.len(),
        1,
        "CARBON-016: partial DR extent must be uploaded once across repeated scans, got: {keys:?}"
    );
    assert!(keys[0].ends_with("0_1.dat"), "unexpected key: {}", keys[0]);
    assert!(
        update_rx.try_recv().is_err(),
        "partial upload must not notify SM as canonical Flushed"
    );
}
