//! Run against a disposable Lake Stream cluster. See the component README.
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::types::{Epoch, ExtentState, NodeState};
use slatedb::{Db, WriteBatch, config::Settings, object_store::local::LocalFileSystem};
use slatedb_wal::{Config, LakeWal, StorageClass, StreamId};
use std::{
    env, fs,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().collect();
    let [_, mode, addr, dir, rf, class, count, size] = args.as_slice() else {
        return Err("usage: wal_probe seed|recover|bench SM_ADDR EMPTY_DIR RF journal_s3|s3|memory COUNT VALUE_BYTES".into());
    };
    let dir = PathBuf::from(dir);
    let count = count.parse::<usize>()?;
    let size = size.parse::<usize>()?;
    assert!(count > 0 && size > 0);
    let generation = if mode == "recover" {
        fs::read_to_string(dir.join("generation"))?.parse()?
    } else {
        fs::create_dir(&dir)?;
        let g = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        fs::write(dir.join("generation"), g.to_string())?;
        g
    };
    let mut cfg = Config::new(format!("slatedb-{generation}"), generation);
    cfg.replication_factor = rf.parse()?;
    cfg.storage_class = match class.as_str() {
        "journal_s3" => StorageClass::JournalS3,
        "s3" => StorageClass::S3,
        "memory" => StorageClass::Memory,
        _ => return Err("unknown class".into()),
    };
    cfg.allow_volatile = mode == "bench";
    let in_flight = env::var("WAL_IN_FLIGHT")
        .unwrap_or_else(|_| "1".into())
        .parse::<usize>()?;
    cfg.max_in_flight = in_flight;
    if let Ok(ms) = env::var("WAL_KEEPALIVE_MS") {
        cfg.producer_keepalive = Duration::from_millis(ms.parse()?);
    }
    let client = Arc::new(ClusterClient::new(vec![addr.clone()]));
    let sm = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while sm
        .describe_node(None)
        .await?
        .iter()
        .filter(|n| n.state == NodeState::Alive)
        .count()
        < cfg.replication_factor as usize
    {
        assert!(Instant::now() < deadline, "waiting for nodes");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let wal = match mode.as_str() {
        "seed" | "bench" => {
            let wal = LakeWal::create(client.clone(), cfg).await?;
            let id = wal.stream_id();
            let (_, epoch, _) = client
                .wait_stream_ready(id, Duration::from_secs(10))
                .await?;
            fs::write(dir.join("id"), id.0.to_string())?;
            fs::write(dir.join("epoch"), epoch.0.to_string())?;
            wal
        }
        "recover" => {
            let id = StreamId(fs::read_to_string(dir.join("id"))?.parse()?);
            let epoch = Epoch(fs::read_to_string(dir.join("epoch"))?.parse()?);
            let (new_epoch, _) = sm.seal(id, epoch).await?;
            assert!(new_epoch.0 > epoch.0);
            LakeWal::open(client.clone(), cfg, id).await?
        }
        _ => return Err("unknown mode".into()),
    };
    let id = wal.stream_id();
    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir)?);
    let settings = Settings {
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: None,
        ..Settings::default()
    };
    let db = Db::builder("db", store)
        .with_settings(settings)
        .with_wal_writer(Box::new(wal))
        .build()
        .await?;
    if mode == "recover" {
        for i in 0..count {
            for suffix in [0, 1] {
                assert_eq!(
                    db.get(format!("{i}/{suffix}").as_bytes()).await?.as_deref(),
                    Some(vec![i as u8; size].as_slice()),
                    "batch {i} key {suffix}"
                );
            }
        }
        db.put(b"after", b"recovered")
            .await?
            .await_durable()
            .await?;
        if let Ok(idle_ms) = env::var("WAL_IDLE_CHECK_MS") {
            let idle_ms = idle_ms.parse::<u64>()?;
            // Same producer ID on a business stream: only this WAL should stay live.
            let business = client
                .create_stream(
                    &format!("business-{generation}"),
                    rf.parse()?,
                    StorageClass::JournalS3,
                    common::types::TimestampType::LogAppendTime,
                    common::types::ExtentPolicy::default(),
                )
                .await?;
            client
                .wait_stream_ready(business, Duration::from_secs(10))
                .await?;
            let business_entry = |base_sequence| client::AppendEntryInput {
                payload: bytes::Bytes::from_static(b"ordinary"),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: Some(common::types::EntrySequence {
                    producer_id: 1,
                    producer_epoch: 1,
                    base_sequence,
                }),
            };
            client
                .append_entries(business, &[business_entry(0)], None)
                .await?;
            let before = client.query_primary_offset(id).await?;
            tokio::time::sleep(Duration::from_millis(idle_ms)).await;
            assert!(client.query_primary_offset(id).await? > before);
            assert!(matches!(
                client
                    .append_entries(business, &[business_entry(1)], None)
                    .await,
                Err(common::errors::StorageError::UnknownProducerId { .. })
            ));
            db.put(b"after-idle", b"active")
                .await?
                .await_durable()
                .await?;
            println!(
                "recovered {count} acknowledged two-key batches; post-idle WAL ACK ok; ordinary producer expired"
            );
        } else {
            println!("recovered {count} acknowledged two-key batches; post-restart ACK ok");
        }
    } else {
        let mut samples = Vec::with_capacity(count);
        let begin = Instant::now();
        let depth = if mode == "seed" {
            16
        } else {
            env::var("WAL_DEPTH")
                .unwrap_or_else(|_| "1".into())
                .parse::<usize>()?
        };
        assert!(depth > 0);
        use futures_util::{StreamExt, stream};
        let mut writes = stream::iter(0..count)
            .map(|i| {
                let db = &db;
                async move {
                    let mut batch = WriteBatch::new();
                    let value = vec![i as u8; size];
                    batch.put(format!("{i}/0").as_bytes(), &value);
                    if mode == "seed" {
                        batch.put(format!("{i}/1").as_bytes(), &value);
                    }
                    let t = Instant::now();
                    db.write(batch).await?.await_durable().await?;
                    Ok::<_, slatedb::Error>(t.elapsed().as_nanos())
                }
            })
            .buffer_unordered(depth);
        while let Some(elapsed) = writes.next().await {
            samples.push(elapsed?);
        }
        drop(writes);
        let elapsed = begin.elapsed();
        samples.sort_unstable();
        let pct = |p: usize| samples[(count * p).div_ceil(1000) - 1] as f64 / 1000.;
        println!(
            "{mode} rf={rf} class={class} count={count} depth={depth} in_flight={in_flight} bytes={size} ops/s={:.1} durable_us p50={:.1} p95={:.1} p99={:.1} p99.9={:.1}",
            count as f64 / elapsed.as_secs_f64(),
            pct(500),
            pct(950),
            pct(990),
            pct(999)
        );
        if mode == "seed" {
            let extents = client.describe_stream(id, 0).await?;
            assert_eq!(extents.len(), 1);
            assert_eq!(extents[0].state, ExtentState::Mutable);
            // Reconstruct a retry from the last committed WAL entries. The fresh
            // stream has header at 0, epoch-1 fence at 1 and data starting at 2.
            let high = client.query_primary_offset(id).await?;
            assert_eq!(high.0, count as u64 + 2);
            let n = count.min(5) as u32;
            let start = common::types::Offset(high.0 - u64::from(n));
            let (records, _, _, _) = client
                .read_extent_bounded(id, &extents[0], start, n, 0)
                .await?;
            let mut retry: Vec<_> = records
                .into_iter()
                .map(|r| client::AppendEntryInput {
                    payload: r.payload,
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: Some(common::types::EntrySequence {
                        producer_id: 1,
                        producer_epoch: 1,
                        base_sequence: (r.offset.0 - 1) as i32,
                    }),
                })
                .collect();
            assert_eq!(retry.len(), n as usize);
            let ack = client.append_entries(id, &retry, None).await?;
            assert_eq!(ack.base_offset, start);
            assert_eq!(ack.offset_span, n);
            assert_eq!(client.query_primary_offset(id).await?, high);
            let stale = retry[0].sequence.as_mut().unwrap();
            stale.producer_epoch = 0;
            stale.base_sequence = 0;
            assert!(matches!(
                client.append_entries(id, &retry[..1], None).await,
                Err(common::errors::StorageError::InvalidProducerEpoch { .. })
            ));
            assert_eq!(client.query_primary_offset(id).await?, high);
            println!("deduplicated {n} entries; stale epoch rejected; tail unchanged");
            // Deliberately skip destructors, DB close and MemTable flushing.
            std::process::exit(0);
        }
    }
    db.close().await?;
    Ok(())
}
