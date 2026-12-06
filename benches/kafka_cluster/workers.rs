use std::collections::HashMap;
use std::sync::Arc;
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
use crate::stats::RoleCounters;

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
    // Kafka requires max.in.flight.requests.per.connection <= 5 and acks=all for idempotence.
    let enable_idempotence = cfg.max_in_flight_reqs <= 5 && (cfg.acks == "all" || cfg.acks == "-1");
    props.insert("enable.idempotence".into(), enable_idempotence.to_string());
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
) {
    let template = vec![0xABu8; cfg.payload_bytes];
    let payload_len = cfg.payload_bytes as u64;
    let embed_e2e = cfg.embed_e2e();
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

        // Preload partition metadata so first-send latency excludes metadata fetch.
        if let Err(e) = producer.partitions_for(&cfg.topic).await {
            warn!("producer {producer_id}: metadata preload failed: {e}");
            counters.record_error();
            let _ = producer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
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

            let rec =
                ProducerRecord::with_partition_key(cfg.topic.clone(), Some(0), None, Some(value))
                    .expect("valid ProducerRecord");

            let started_at = Instant::now();
            let cb_counters = Arc::clone(&counters);
            let cb = callback::new(move |_meta, err| {
                if let Some(e) = err {
                    warn!("producer {producer_id}: delivery error: {e}");
                    cb_counters.record_error();
                } else {
                    cb_counters.record_success(1, payload_len, started_at.elapsed());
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
        cfg.fetch_max_bytes.to_string(),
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
    mut ready_barrier: Option<Arc<Barrier>>,
) {
    let tp = TopicPartition::new(cfg.topic.as_str(), 0);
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

        if let Err(e) = consumer.assign(vec![tp.clone()]).await {
            warn!("consumer {consumer_id}: assign failed: {e}");
            counters.record_error();
            let _ = consumer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
        }

        let seek_res = match cfg.mode {
            BenchMode::Both => consumer.seek_to_end(std::slice::from_ref(&tp)).await,
            BenchMode::Consume => consumer.seek_to_beginning(std::slice::from_ref(&tp)).await,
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

        // Force eager offset resolution before releasing the startup barrier in `both` mode.
        let initial_pos = match consumer.position(&tp).await {
            Ok(pos) => pos,
            Err(e) => {
                warn!("consumer {consumer_id}: initial position failed: {e}");
                counters.record_error();
                let _ = consumer.close().await;
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                counters.record_reconnect();
                continue 'outer;
            }
        };

        let mut cached_end_offset: Option<i64> = if cfg.consume_loop {
            consumer
                .end_offsets(std::slice::from_ref(&tp))
                .await
                .ok()
                .and_then(|m| m.get(&tp).copied())
        } else {
            None
        };
        if cfg.mode == BenchMode::Consume && cached_end_offset == Some(initial_pos) {
            warn!(
                "consumer {consumer_id}: partition 0 is empty (offset={initial_pos}); waiting for writes"
            );
        } else {
            info!(
                "consumer {consumer_id}: assigned {}[0] at offset={initial_pos}",
                cfg.topic
            );
        }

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

                        counters.record_success(count, total_bytes, poll_elapsed);
                        counters.record_e2e_batch(&e2e_buf);
                    } else if cfg.consume_loop {
                        // Wrap back to earliest offset once we catch up to the partition end.
                        let pos = consumer.position(&tp).await.unwrap_or(0);
                        let end = match cached_end_offset {
                            Some(e) if pos < e => e,
                            _ => {
                                let fresh = consumer
                                    .end_offsets(std::slice::from_ref(&tp))
                                    .await
                                    .ok()
                                    .and_then(|m| m.get(&tp).copied())
                                    .unwrap_or(0);
                                cached_end_offset = Some(fresh);
                                fresh
                            }
                        };
                        if end > initial_pos
                            && pos >= end
                            && let Err(e) =
                                consumer.seek_to_beginning(std::slice::from_ref(&tp)).await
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
