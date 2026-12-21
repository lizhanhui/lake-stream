use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use confluent_kafka::common::TopicPartition;
use confluent_kafka::common::serialization::{ByteArraySerializer, BytesDeserializer};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
use confluent_kafka::producer::{
    KafkaProducer, Producer, ProducerConfig, ProducerRecord, callback,
};
use log::{info, warn};
use tokio::sync::{Barrier, Semaphore};
use tokio::time::sleep;

use crate::config::{
    BenchConfig, BenchMode, extract_e2e_sent_ns, past_deadline, stamp_e2e_payload,
};
use crate::stats::{PartitionProgress, RoleCounters};

fn build_producer(
    cfg: &BenchConfig,
    producer_id: usize,
) -> Result<KafkaProducer<Vec<u8>, Vec<u8>>, confluent_kafka::common::Error> {
    let mut props = HashMap::new();
    props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    props.insert(
        "client.id".into(),
        format!("lake-stream-kafka-bench-p{producer_id}"),
    );
    props.insert(
        "enable.idempotence".into(),
        cfg.enable_idempotence.to_string(),
    );
    props.insert("acks".into(), cfg.acks.clone());
    props.insert("compression.type".into(), cfg.compression.clone());
    props.insert("batch.size".into(), cfg.batch_bytes.to_string());
    props.insert("linger.ms".into(), cfg.linger_ms.to_string());
    props.insert(
        "max.in.flight.requests.per.connection".into(),
        cfg.max_in_flight_reqs.to_string(),
    );
    props.insert("buffer.memory".into(), (64 * 1024 * 1024).to_string());
    props.insert("retries".into(), i32::MAX.to_string());
    props.insert("retry.backoff.ms".into(), "5".into());
    props.insert("retry.backoff.max.ms".into(), "500".into());
    props.insert("request.timeout.ms".into(), "10000".into());
    props.insert("delivery.timeout.ms".into(), "30000".into());

    let pcfg = ProducerConfig::new(&props)?;
    KafkaProducer::new(pcfg, ByteArraySerializer::new(), ByteArraySerializer::new())
}

pub(crate) async fn producer_task(
    producer_id: usize,
    cfg: Arc<BenchConfig>,
    bench_start: Instant,
    deadline: Option<Instant>,
    counters: Arc<RoleCounters>,
    progress: Arc<[PartitionProgress]>,
) {
    let template = vec![0xABu8; cfg.payload_bytes];
    let payload_len = cfg.payload_bytes as u64;
    let embed_e2e = cfg.embed_e2e();
    let topic_names = cfg.topic_names();
    let total_parts = cfg.total_partitions();

    // Shard disjoint topic-partitions across producers when `total_parts >= num_producers`
    // so each producer's RecordAccumulator tracks `total_parts / num_producers` partitions
    // instead of contending across all partitions on every producer.
    let mut targets: Vec<(String, i32, usize)> = Vec::new();
    let mut owned_topics: Vec<String> = Vec::new();
    let mut flat_idx = 0usize;
    let shard_producers = total_parts >= cfg.num_producers;
    for t in &topic_names {
        let mut topic_used = false;
        for p in 0..cfg.num_partitions {
            if !shard_producers || (flat_idx % cfg.num_producers == producer_id) {
                targets.push((t.clone(), p, flat_idx));
                topic_used = true;
            }
            flat_idx += 1;
        }
        if topic_used {
            owned_topics.push(t.clone());
        }
    }
    let total_targets = targets.len();
    let mut next_target = if shard_producers {
        0
    } else {
        (producer_id * total_targets) / cfg.num_producers.max(1)
    };
    let sticky_burst = cfg.sticky_burst.max(1);
    let mut burst_sent = 0usize;
    let mut backoff = Duration::from_millis(100);
    let max_backoff = Duration::from_secs(5);

    'outer: loop {
        if past_deadline(deadline) {
            break;
        }

        let producer = match build_producer(&cfg, producer_id) {
            Ok(p) => p,
            Err(e) => {
                warn!("producer {producer_id}: init failed: {e}");
                counters.record_error();
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                continue 'outer;
            }
        };

        // Preload partition metadata for owned topics so first-send latency excludes metadata fetch.
        for t in &owned_topics {
            if let Err(e) = producer.partitions_for(t).await {
                warn!("producer {producer_id}: metadata preload failed for '{t}': {e}");
                counters.record_error();
                let _ = producer.close().await;
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                counters.record_reconnect();
                continue 'outer;
            }
        }

        backoff = Duration::from_millis(100);
        let in_flight = Arc::new(Semaphore::new(cfg.pipeline_records));

        while !past_deadline(deadline) {
            let permit = match in_flight.clone().acquire_owned().await {
                Ok(p) => p,
                Err(_) => break 'outer,
            };
            if past_deadline(deadline) {
                drop(permit);
                break;
            }

            let value = if embed_e2e {
                stamp_e2e_payload(&template, cfg.run_id, bench_start)
            } else {
                template.clone()
            };

            let (ref target_topic, target_partition, partition_idx) = targets[next_target];
            burst_sent += 1;
            if burst_sent >= sticky_burst {
                burst_sent = 0;
                next_target = (next_target + 1) % total_targets;
            }

            let rec = ProducerRecord::with_partition_key(
                target_topic.clone(),
                Some(target_partition),
                None,
                Some(value),
            )
            .expect("valid ProducerRecord");

            let started_at = Instant::now();
            let cb_counters = Arc::clone(&counters);
            let live = Arc::clone(&progress);
            let cb = callback::new(move |_meta, err| {
                if let Some(e) = err {
                    warn!("producer {producer_id}: delivery error: {e}");
                    cb_counters.record_error();
                } else {
                    if let Some(partition) = live.get(partition_idx) {
                        partition.produced.fetch_add(1, Ordering::Relaxed);
                    }
                    cb_counters.record_success(producer_id, 1, payload_len, started_at.elapsed());
                }
                drop(permit);
            });

            if let Err(e) = producer.send_with_callback(rec, Some(Box::new(cb))).await {
                warn!("producer {producer_id}: send failed ({e}) -- recreating producer");
                counters.record_error();
                counters.record_reconnect();
                let _ = producer.close().await;
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                continue 'outer;
            }
        }

        let _ = tokio::time::timeout(Duration::from_secs(3), producer.flush()).await;
        let _ = producer.close().await;
        break 'outer;
    }

    info!("producer {producer_id}: shutting down");
}

fn build_consumer(
    cfg: &BenchConfig,
    consumer_id: usize,
) -> Result<KafkaConsumer<Bytes, Bytes>, confluent_kafka::common::Error> {
    let mut props = HashMap::new();
    props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    props.insert(
        "client.id".into(),
        format!("lake-stream-kafka-bench-c{consumer_id}"),
    );
    props.insert("group.protocol".into(), "consumer".into());
    props.insert(
        "group.id".into(),
        format!("bench-kafka-{}-c{consumer_id}", cfg.run_id),
    );
    props.insert("enable.auto.commit".into(), "false".into());
    props.insert(
        "auto.offset.reset".into(),
        if cfg.mode == BenchMode::Both {
            "latest".into()
        } else {
            "earliest".into()
        },
    );
    props.insert("fetch.min.bytes".into(), cfg.fetch_min_bytes.to_string());
    props.insert("fetch.max.bytes".into(), cfg.fetch_max_bytes.to_string());
    props.insert(
        "max.partition.fetch.bytes".into(),
        cfg.partition_fetch_max_bytes.to_string(),
    );
    props.insert(
        "fetch.max.wait.ms".into(),
        cfg.fetch_max_wait_ms.to_string(),
    );
    props.insert("max.poll.records".into(), cfg.max_poll_records.to_string());
    props.insert("retry.backoff.ms".into(), "5".into());
    props.insert("retry.backoff.max.ms".into(), "500".into());

    let ccfg = ConsumerConfig::new(&props)?;
    KafkaConsumer::new(ccfg, BytesDeserializer::new(), BytesDeserializer::new())
}

pub(crate) async fn consumer_task(
    consumer_id: usize,
    cfg: Arc<BenchConfig>,
    bench_start: Instant,
    counters: Arc<RoleCounters>,
    progress: Arc<[PartitionProgress]>,
    mut ready_barrier: Option<Arc<Barrier>>,
) {
    let active_consumers = cfg.active_consumers();
    let topic_names = cfg.topic_names();
    let topic_indices: HashMap<&str, usize> = topic_names
        .iter()
        .enumerate()
        .map(|(i, t)| (t.as_str(), i))
        .collect();
    let mut expected_offsets = HashMap::new();
    let mut assigned_tps: Vec<TopicPartition> = Vec::new();
    let mut flat_idx = 0usize;
    for t in &topic_names {
        for p in 0..cfg.num_partitions {
            if flat_idx % active_consumers == consumer_id {
                assigned_tps.push(TopicPartition::new(t.as_str(), p));
            }
            flat_idx += 1;
        }
    }
    if assigned_tps.is_empty() {
        if let Some(b) = ready_barrier.take() {
            let _ = b.wait().await;
        }
        return;
    }

    let expected_run_id = if cfg.embed_e2e() {
        Some(cfg.run_id)
    } else {
        None
    };
    let poll_timeout = Duration::from_millis(cfg.fetch_max_wait_ms.max(20));
    let mut backoff = Duration::from_millis(100);
    let max_backoff = Duration::from_secs(5);
    let mut e2e_buf: Vec<u64> = Vec::with_capacity(cfg.max_poll_records);

    'outer: loop {
        let mut consumer = match build_consumer(&cfg, consumer_id) {
            Ok(c) => c,
            Err(e) => {
                warn!("consumer {consumer_id}: init failed: {e}");
                counters.record_error();
                if let Some(b) = ready_barrier.take() {
                    let _ = b.wait().await;
                }
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                continue 'outer;
            }
        };

        if let Err(e) = consumer.assign(assigned_tps.clone()).await {
            warn!("consumer {consumer_id}: assign failed: {e}");
            counters.record_error();
            let _ = consumer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
        }

        let seek_res = match cfg.mode {
            BenchMode::Both => consumer.seek_to_end(&assigned_tps).await,
            BenchMode::Consume => consumer.seek_to_beginning(&assigned_tps).await,
            BenchMode::Produce => Ok(()),
        };
        if let Err(e) = seek_res {
            warn!("consumer {consumer_id}: seek failed: {e}");
            counters.record_error();
            let _ = consumer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
        }

        // Force eager offset resolution for all assigned partitions before releasing the startup barrier.
        let mut initial_positions: HashMap<TopicPartition, i64> =
            HashMap::with_capacity(assigned_tps.len());
        for (local_idx, tp) in assigned_tps.iter().enumerate() {
            match consumer.position(tp).await {
                Ok(pos) => {
                    // Assignment is round-robin. Do not forget a gap if a reconnect
                    // resolves a newer tail than the last successfully delivered record.
                    if !progress.is_empty() {
                        expected_offsets
                            .entry(consumer_id + local_idx * active_consumers)
                            .or_insert(pos);
                    }
                    initial_positions.insert(tp.clone(), pos);
                }
                Err(e) => {
                    warn!("consumer {consumer_id}: initial position failed for {tp:?}: {e}");
                    counters.record_error();
                    let _ = consumer.close().await;
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(max_backoff);
                    counters.record_reconnect();
                    continue 'outer;
                }
            }
        }

        let mut cached_end_offsets: Option<HashMap<TopicPartition, i64>> = if cfg.consume_loop {
            consumer.end_offsets(&assigned_tps).await.ok()
        } else {
            None
        };
        info!(
            "consumer {consumer_id}: assigned {} topic-partition(s)",
            assigned_tps.len()
        );

        if let Some(b) = ready_barrier.take() {
            let _ = b.wait().await;
        }

        loop {
            let started_at = Instant::now();
            match consumer.poll(poll_timeout).await {
                Ok(records) => {
                    let poll_elapsed = started_at.elapsed();
                    backoff = Duration::from_millis(100);
                    let count = records.count() as u64;
                    if count > 0 {
                        let now_ns = bench_start.elapsed().as_nanos() as u64;
                        let mut total_bytes: u64 = 0;
                        e2e_buf.clear();

                        for rec in &records {
                            if !progress.is_empty() {
                                let idx = topic_indices[rec.topic()] * cfg.num_partitions as usize
                                    + rec.partition() as usize;
                                let expected =
                                    expected_offsets.get_mut(&idx).expect("assigned partition");
                                progress[idx].delivered(expected, rec.offset());
                            }
                            if let Some(k) = rec.key() {
                                total_bytes += k.len() as u64;
                            }
                            if let Some(v) = rec.value() {
                                total_bytes += v.len() as u64;
                                if let Some(run_id) = expected_run_id
                                    && let Some(sent_ns) = extract_e2e_sent_ns(v, run_id)
                                    && now_ns >= sent_ns
                                {
                                    e2e_buf.push(((now_ns - sent_ns) / 1_000).max(1));
                                }
                            }
                        }

                        counters.record_success(consumer_id, count, total_bytes, poll_elapsed);
                        counters.record_e2e_batch(consumer_id, &e2e_buf);
                    } else if cfg.consume_loop {
                        // Wrap back to earliest offset once all assigned partitions catch up to end.
                        let ends = match &cached_end_offsets {
                            Some(m) => m.clone(),
                            None => {
                                let fresh = consumer
                                    .end_offsets(&assigned_tps)
                                    .await
                                    .unwrap_or_default();
                                cached_end_offsets = Some(fresh.clone());
                                fresh
                            }
                        };
                        let mut to_wrap: Vec<TopicPartition> = Vec::new();
                        for tp in &assigned_tps {
                            let pos = consumer.position(tp).await.unwrap_or(0);
                            let init = initial_positions.get(tp).copied().unwrap_or(0);
                            let end = ends.get(tp).copied().unwrap_or(0);
                            if end > init && pos >= end {
                                to_wrap.push(tp.clone());
                            }
                        }
                        if !to_wrap.is_empty()
                            && let Err(e) = consumer.seek_to_beginning(&to_wrap).await
                        {
                            warn!("consumer {consumer_id}: wrap seek_to_beginning failed: {e}");
                            counters.record_error();
                        }
                    }
                }
                Err(e) => {
                    warn!("consumer {consumer_id}: poll error ({e}) -- recreating consumer");
                    counters.record_error();
                    counters.record_reconnect();
                    let _ = consumer.close().await;
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(max_backoff);
                    continue 'outer;
                }
            }
        }
    }
}
