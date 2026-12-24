//! Native RPC adapter for the Python readiness suite. One JSON request per invocation.
use bytes::Bytes;
use client::{
    AppendEntryInput, ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient,
};
use common::config::ExtentNodeConfig;
use common::types::{
    EntrySequence, Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId,
    TimestampType,
};
use extent_node::{s3::S3Client, s3_reader::S3ReadCache};
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

fn payload(sid: StreamId, n: u64, size: usize) -> Bytes {
    let mut b = vec![(n % 251) as u8; size];
    b[..4].copy_from_slice(&sid.0.to_le_bytes());
    b[4..12].copy_from_slice(&n.to_le_bytes());
    Bytes::from(b)
}

async fn metadata(sm: &StreamClient, sid: StreamId) -> Value {
    let mut exts = sm
        .describe_stream(sid, 10000, sm.request_timeout())
        .await
        .unwrap();
    exts.sort_by_key(|e| e.extent_id);
    Value::Array(
        exts.iter()
            .map(|e| {
                json!({
                    "id": e.extent_id, "ep": e.epoch.0, "start": e.start_offset,
                    "end": e.end_offset, "state": format!("{:?}", e.state), "key": e.s3_key
                })
            })
            .collect(),
    )
}

async fn cold(sm: &StreamClient, sid: StreamId, size: usize) -> Value {
    let cfg = common::config::load_config_from_file::<ExtentNodeConfig>(
        &std::env::var("PROBE_CONFIG").unwrap(),
    )
    .unwrap();
    let store = S3Client::new(&cfg.object_storage).await.unwrap();
    let reader = S3ReadCache::default();
    let mut exts = sm
        .describe_stream(sid, 10000, sm.request_timeout())
        .await
        .unwrap();
    exts.sort_by_key(|e| e.extent_id);
    let mut cursor = 0;
    for e in exts {
        if e.state == ExtentState::Mutable {
            continue;
        }
        assert_eq!(e.start_offset, cursor);
        while cursor < e.end_offset {
            let rows = reader
                .read_extent_by_key(
                    &store,
                    e.s3_key.as_deref().unwrap(),
                    sid,
                    ExtentId(e.extent_id),
                    cursor,
                    256,
                )
                .await
                .unwrap();
            assert!(!rows.is_empty(), "premature EOF at {cursor}");
            for r in rows {
                assert_eq!(r.offset, Offset(cursor));
                assert!(
                    r.payload == payload(sid, cursor, size),
                    "payload mismatch sid={sid} offset={cursor}"
                );
                cursor += 1;
            }
        }
        assert_eq!(cursor, e.end_offset);
    }
    json!({"verified":cursor})
}

async fn invoke(req: &Value) -> Value {
    let addr = req["sm"].as_str().unwrap();
    let sid = StreamId(req["sid"].as_u64().unwrap_or(0) as u32);
    let epoch = Epoch(req["ep"].as_u64().unwrap_or(1) as u32);
    let size = req["size"].as_u64().unwrap_or(4096) as usize;
    let start = req["start"].as_u64().unwrap_or(0);
    let op = req["op"].as_str().unwrap();
    let sm = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    match op {
        "create" => {
            let cap = req["capacity"].as_u64().unwrap_or(262144) as u32;
            let id = sm
                .create_stream(
                    req["name"].as_str().unwrap(),
                    req["rf"].as_u64().unwrap() as u8,
                    StorageClass::JournalS3,
                    TimestampType::LogAppendTime,
                    ExtentPolicy {
                        min_capacity: cap,
                        max_capacity: cap,
                        cache: 128,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let (_, ep, primary) = sm
                .wait_stream_ready(id, sm.request_timeout())
                .await
                .unwrap();
            json!({"sid":id.0,"ep":ep.0,"primary":primary})
        }
        "route" => {
            let (_, ep, primary) = sm
                .wait_stream_ready(sid, sm.request_timeout())
                .await
                .unwrap();
            json!({"ep":ep.0,"primary":primary})
        }
        "describe" => metadata(&sm, sid).await,
        "transitions" => json!(sm.describe_transitions(sid, 100).await.unwrap()),
        "cold" => cold(&sm, sid, size).await,
        "seal" => match sm.seal(sid, epoch).await {
            Ok((ep, p)) => json!({"ep":ep.0,"primary":p}),
            Err(e) => json!({"error":format!("{:?}",e.wire_error_code())}),
        },
        "race" => {
            let mut clients = Vec::new();
            for _ in 0..12 {
                clients.push(
                    StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                        .await
                        .unwrap(),
                );
            }
            let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(clients.len()));
            let mut tasks = tokio::task::JoinSet::new();
            for c in clients {
                let gate = barrier.clone();
                tasks.spawn(async move {
                    gate.wait().await;
                    c.seal(sid, epoch).await.map(|r| r.0.0).ok()
                });
            }
            let mut replies = Vec::new();
            while let Some(r) = tasks.join_next().await {
                replies.push(r.unwrap());
            }
            json!({"epochs":replies})
        }
        "write" => {
            let node = StreamClient::connect(
                req["primary"].as_str().unwrap(),
                DEFAULT_CONNECT_TIMEOUT,
                DEFAULT_REQUEST_TIMEOUT,
            )
            .await
            .unwrap();
            let mut ids = Vec::new();
            for n in start..start + req["count"].as_u64().unwrap() {
                match node.append(sid, epoch, payload(sid, n, size)).await {
                    Ok(a) => {
                        assert_eq!(a.offset, Offset(n));
                        assert_eq!(a.epoch, epoch);
                        ids.push(a.extent_id.0);
                    }
                    Err(e) => {
                        return json!({"ids":ids,"error":format!("{:?}",e.wire_error_code()),"reason":e.to_string()});
                    }
                }
            }
            json!({"ids":ids})
        }
        "traffic" => traffic(req).await,
        _ => panic!("unknown operation"),
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() {
    let req: Value = serde_json::from_str(&std::env::args().nth(1).unwrap()).unwrap();
    let deadline = req["timeout"].as_u64().unwrap_or(60);
    let out = timeout(Duration::from_secs(deadline), invoke(&req))
        .await
        .expect("probe deadline exceeded");
    println!("PROBE {out}");
}

// A persistent driver keeps traffic running across SSH-controlled process changes.
async fn traffic(req: &Value) -> Value {
    let mut jobs = tokio::task::JoinSet::new();
    for item in req["streams"].as_array().unwrap() {
        let sid = StreamId(item["sid"].as_u64().unwrap() as u32);
        let pace = Duration::from_millis(item["pace"].as_u64().unwrap());
        let path = req["dir"].as_str().unwrap().to_owned();
        let addr = req["sm"].as_str().unwrap().to_owned();
        let retry = req["retry"].as_bool().unwrap_or(false);
        jobs.spawn(async move {
            let client = ClusterClient::connect(&addr).await.unwrap();
            let dir = Path::new(&path);
            let mut n = 0u64;
            let mut reads = 0;
            let mut retries = 0;
            let mut errors = 0;
            let mut latencies = Vec::new();
            let mut last = Instant::now();
            let mut gap = Duration::ZERO;
            let mut previous_epoch = 0;
            let mut handoffs = 0;
            let mut last_report = Instant::now();
            let mut pending = None;
            loop {
                if dir.join("stop").exists() && pending.is_none() {
                    break;
                }
                let began = *pending.get_or_insert_with(Instant::now);
                let batch = [AppendEntryInput {
                    payload: payload(sid, n, 4096),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: Some(EntrySequence {
                        producer_id: 700_000 + sid.0 as i64,
                        producer_epoch: 0,
                        base_sequence: n as i32,
                    }),
                }];
                let Ok(ack) = client.append_entries(sid, &batch, None).await else {
                    errors += 1;
                    sleep(Duration::from_millis(40)).await;
                    continue;
                };
                assert_eq!(
                    ack.base_offset,
                    Offset(n),
                    "duplicate or missing sequence sid={sid}"
                );
                if previous_epoch != 0 && previous_epoch != ack.epoch.0 {
                    handoffs += 1;
                }
                previous_epoch = ack.epoch.0;
                if retry && (n.is_multiple_of(10) || dir.join("retry").exists()) {
                    // Re-submit the same sequence while its first retry may still be in flight.
                    let (a, b) = tokio::join!(
                        client.append_entries(sid, &batch, None),
                        client.append_entries(sid, &batch, None),
                    );
                    for r in [a, b] {
                        match r {
                            Ok(dup) => {
                                assert_eq!(dup.base_offset, ack.base_offset);
                                retries += 1;
                            }
                            Err(_) => errors += 1,
                        }
                    }
                }
                latencies.push(began.elapsed().as_micros() as u64);
                pending = None;
                gap = gap.max(last.elapsed());
                last = Instant::now();
                if n.is_multiple_of(5) || retry {
                    match client.read(sid, Offset(n), 1).await {
                        Ok(rows) if !rows.is_empty() => {
                            assert_eq!(rows[0].offset, Offset(n));
                            assert!(rows[0].payload == batch[0].payload, "corrupt live read");
                            reads += 1;
                        }
                        _ => errors += 1,
                    }
                }
                n += 1;
                if n == 1 || last_report.elapsed() >= Duration::from_millis(250) {
                    let tmp = dir.join(format!("progress-{sid}.tmp"));
                    std::fs::write(&tmp, n.to_string()).unwrap();
                    std::fs::rename(tmp, dir.join(format!("progress-{sid}"))).unwrap();
                    last_report = Instant::now();
                }
                sleep(pace).await;
            }
            gap = gap.max(last.elapsed());
            latencies.sort_unstable();
            let p99 = if latencies.is_empty() {
                0.0
            } else {
                latencies[(latencies.len() - 1) * 99 / 100] as f64 / 1000.0
            };
            json!({
                "sid": sid.0,
                "acked": n,
                "reads": reads,
                "retries": retries,
                "errors": errors,
                "handoffs": handoffs,
                "max_gap_ms": gap.as_millis(),
                "p99_ms": p99,
            })
        });
    }
    let mut reports = Vec::new();
    while let Some(r) = jobs.join_next().await {
        reports.push(r.unwrap());
    }
    json!(reports)
}
