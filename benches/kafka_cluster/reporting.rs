use std::time::Duration;

use hdrhistogram::Histogram;

use crate::config::BenchConfig;
use crate::stats::{CumulativeStats, RoleCounters, RoleSnapshot};

pub(crate) fn print_header(cfg: &BenchConfig) {
    let show_e2e = cfg.embed_e2e();
    let rule = if show_e2e {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    } else {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    };

    eprintln!();
    eprintln!("{rule}");
    eprintln!(
        "  Kafka Cluster Benchmark (confluent-kafka)  |  mode={}  topics={}×{}p ({}p)  RF={}  producers={}  consumers={}  payload={}B  batch={}B  linger={}ms  inflight={}  idemp={}  pipe={}  acks={}  comp={}",
        cfg.mode.as_str(),
        cfg.num_topics,
        cfg.num_partitions,
        cfg.total_partitions(),
        cfg.replication_factor,
        if cfg.mode.runs_producer() {
            cfg.num_producers
        } else {
            0
        },
        if cfg.mode.runs_consumer() {
            cfg.active_consumers()
        } else {
            0
        },
        cfg.payload_bytes,
        cfg.batch_bytes,
        cfg.linger_ms,
        cfg.max_in_flight_reqs,
        cfg.enable_idempotence,
        cfg.pipeline_records,
        cfg.acks,
        cfg.compression,
    );
    eprintln!("{rule}");

    if show_e2e {
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>9}  {:>9}",
            "elapsed",
            "role",
            "rec/sec",
            "MB/sec",
            "ops/sec",
            "errors",
            "reconn",
            "avg",
            "p50",
            "p99",
            "p99.9",
            "max",
            "e2e_avg",
            "e2e_p99"
        );
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>9}  {:>9}",
            "--------",
            "-------",
            "----------",
            "----------",
            "----------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "---------",
            "---------"
        );
    } else {
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
            "elapsed",
            "role",
            "rec/sec",
            "MB/sec",
            "ops/sec",
            "errors",
            "reconn",
            "avg",
            "p50",
            "p99",
            "p99.9",
            "max"
        );
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
            "--------",
            "-------",
            "----------",
            "----------",
            "----------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------"
        );
    }
}

pub(crate) fn report_tick(
    cfg: &BenchConfig,
    elapsed: Duration,
    interval_dur: Duration,
    produce_counters: &RoleCounters,
    consume_counters: &RoleCounters,
    cum_prod: &mut CumulativeStats,
    cum_cons: &mut CumulativeStats,
) {
    let show_e2e = cfg.embed_e2e();
    if cfg.mode.runs_producer() {
        let snap = produce_counters.snapshot_and_reset();
        cum_prod.add(&snap);
        print_interval_row(elapsed, interval_dur, "PRODUCE", &snap, show_e2e);
    }
    if cfg.mode.runs_consumer() {
        let snap = consume_counters.snapshot_and_reset();
        cum_cons.add(&snap);
        print_interval_row(elapsed, interval_dur, "CONSUME", &snap, show_e2e);
    }
}

fn print_interval_row(
    elapsed: Duration,
    interval_dur: Duration,
    role: &str,
    snap: &RoleSnapshot,
    show_e2e: bool,
) {
    let secs = interval_dur.as_secs_f64();
    let rec_s = if secs > 0.0 {
        snap.records as f64 / secs
    } else {
        0.0
    };
    let ops_s = if secs > 0.0 {
        snap.ops as f64 / secs
    } else {
        0.0
    };
    let mb_s = if secs > 0.0 {
        (snap.bytes as f64 / (1024.0 * 1024.0)) / secs
    } else {
        0.0
    };

    let (avg, p50, p99, p999, max) = format_hist_percentiles(&snap.latency_hist);

    if show_e2e {
        let (e2e_avg, e2e_p99) = match &snap.e2e_hist {
            Some(h) if !h.is_empty() => (
                format_us(h.mean() as u64),
                format_us(h.value_at_quantile(0.99)),
            ),
            _ => ("-".into(), "-".into()),
        };
        eprintln!(
            "  {:>7.1}s  {:>7}  {:>10.0}  {:>7.2} MB  {:>10.0}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>9}  {:>9}",
            elapsed.as_secs_f64(),
            role,
            rec_s,
            mb_s,
            ops_s,
            snap.errors,
            snap.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
            e2e_avg,
            e2e_p99,
        );
    } else {
        eprintln!(
            "  {:>7.1}s  {:>7}  {:>10.0}  {:>7.2} MB  {:>10.0}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
            elapsed.as_secs_f64(),
            role,
            rec_s,
            mb_s,
            ops_s,
            snap.errors,
            snap.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
        );
    }
}

pub(crate) fn print_summary(
    cfg: &BenchConfig,
    elapsed: Duration,
    cum_prod: &CumulativeStats,
    cum_cons: &CumulativeStats,
) {
    let show_e2e = cfg.embed_e2e();
    let thin = if show_e2e {
        "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"
    } else {
        "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"
    };
    let rule = if show_e2e {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    } else {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    };
    let secs = elapsed.as_secs_f64().max(1e-6);

    eprintln!("{thin}");
    if cfg.mode.runs_producer() {
        let (avg, p50, p99, p999, max) = format_hist_percentiles(&cum_prod.latency_hist);
        eprintln!(
            "  TOTAL PRODUCE  {:>10.0} rec/s  {:>7.2} MB/s  {:>10.0} ops/s  {} records  {} errors  {} reconn  |  avg {}  p50 {}  p99 {}  p99.9 {}  max {}",
            cum_prod.records as f64 / secs,
            (cum_prod.bytes as f64 / (1024.0 * 1024.0)) / secs,
            cum_prod.ops as f64 / secs,
            cum_prod.records,
            cum_prod.errors,
            cum_prod.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
        );
    }
    if cfg.mode.runs_consumer() {
        let (avg, p50, p99, p999, max) = format_hist_percentiles(&cum_cons.latency_hist);
        eprintln!(
            "  TOTAL CONSUME  {:>10.0} rec/s  {:>7.2} MB/s  {:>10.0} poll/s  {} records  {} errors  {} reconn  |  avg {}  p50 {}  p99 {}  p99.9 {}  max {}",
            cum_cons.records as f64 / secs,
            (cum_cons.bytes as f64 / (1024.0 * 1024.0)) / secs,
            cum_cons.ops as f64 / secs,
            cum_cons.records,
            cum_cons.errors,
            cum_cons.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
        );
        if let Some(ref e2e) = cum_cons.e2e_hist
            && !e2e.is_empty()
        {
            let (e_avg, e_p50, e_p99, e_p999, e_max) = format_hist_percentiles(e2e);
            eprintln!(
                "  TOTAL E2E      produce->consume latency ({} samples)  |  avg {}  p50 {}  p99 {}  p99.9 {}  max {}",
                e2e.len(),
                e_avg,
                e_p50,
                e_p99,
                e_p999,
                e_max,
            );
        }
    }
    eprintln!("{rule}");
}

fn format_hist_percentiles(hist: &Histogram<u64>) -> (String, String, String, String, String) {
    if hist.is_empty() {
        ("-".into(), "-".into(), "-".into(), "-".into(), "-".into())
    } else {
        (
            format_us(hist.mean() as u64),
            format_us(hist.value_at_quantile(0.50)),
            format_us(hist.value_at_quantile(0.99)),
            format_us(hist.value_at_quantile(0.999)),
            format_us(hist.max()),
        )
    }
}

fn format_us(us: u64) -> String {
    if us == 0 {
        "-".into()
    } else if us < 1000 {
        format!("{us}us")
    } else if us < 1_000_000 {
        format!("{:.1}ms", us as f64 / 1000.0)
    } else {
        format!("{:.2}s", us as f64 / 1_000_000.0)
    }
}
