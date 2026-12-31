use std::time::Duration;

use common::stats::StatsLevel;

use super::*;

#[test]
fn will_metrics_export_retry_counts_and_deadline_lag() {
    let metrics = BrokerMetrics::default();
    metrics.mqtt_will_work[4].store(8, Ordering::Relaxed);
    metrics.mqtt_will_retries_total.store(3, Ordering::Relaxed);
    metrics
        .mqtt_will_oldest_overdue_ms
        .store(500, Ordering::Relaxed);
    metrics.record_mqtt_will_dispatch_lag(Duration::from_millis(250));
    let prom = metrics.render_prometheus();
    assert!(prom.contains("lake_broker_mqtt_will_work{state=\"cleanup\"} 8\n"));
    assert!(prom.contains("lake_broker_mqtt_will_retries_total 3\n"));
    assert!(prom.contains("lake_broker_mqtt_will_oldest_overdue_ms 500\n"));
    assert!(prom.contains("lake_broker_mqtt_will_dispatch_lag_us_sum 250000\n"));
}

#[test]
fn lock_free_histogram_exports_fetch_and_slow_produce() {
    let metrics = BrokerMetrics::default();
    metrics.record_kafka_request("Fetch", 0, Some(Duration::from_micros(250)));
    metrics.record_kafka_request("Produce", 1, Some(Duration::from_millis(6)));
    let prom = metrics.render_prometheus();
    assert!(prom.contains("lake_broker_kafka_request_duration_us_count{api=\"Fetch\"} 1"));
    assert!(prom.contains("lake_broker_kafka_request_duration_us_count{api=\"Produce\"} 1"));
    assert!(prom.contains("# TYPE lake_broker_kafka_request_duration_us_max gauge"));
    assert!(prom.contains("lake_broker_kafka_request_duration_us_max{api=\"Produce\"} 6000"));
    assert!(
        prom.contains("lake_broker_kafka_api_responses_total{api=\"Fetch\",error_code=\"0\"} 1")
    );
    assert!(
        prom.contains("lake_broker_kafka_api_responses_total{api=\"Produce\",error_code=\"1\"} 1")
    );
    assert!(prom.contains("le=\"1000\""));
    assert!(prom.contains("le=\"5000\""));
    assert!(prom.contains("le=\"20000\""));
    let last_hist_pos = prom
        .rfind("lake_broker_kafka_request_duration_us_count")
        .expect("histogram count series");
    let first_max_pos = prom
        .find("# TYPE lake_broker_kafka_request_duration_us_max gauge")
        .expect("max gauge header");
    assert!(
        last_hist_pos < first_max_pos,
        "histogram series must not interleave with _max gauge:\n{prom}"
    );
    assert!(metrics.slow.slow_total() >= 1);
    assert!(metrics.format_slow_events().contains("phase=Produce"));
}

#[test]
fn none_duration_skips_synthetic_zero_latency_sample() {
    let metrics = BrokerMetrics::default();
    metrics.record_kafka_request("Fetch", 35, None);
    let prom = metrics.render_prometheus();
    assert!(!prom.contains("lake_broker_kafka_request_duration_us_count"));
    assert!(
        prom.contains("lake_broker_kafka_api_responses_total{api=\"Fetch\",error_code=\"35\"} 1")
    );
}

#[test]
fn tickers_only_skips_histograms() {
    let metrics = BrokerMetrics::default();
    metrics.set_level(StatsLevel::TickersOnly);
    metrics.record_kafka_request("Fetch", 0, Some(Duration::from_micros(100)));
    let prom = metrics.render_prometheus();
    assert!(!prom.contains("lake_broker_kafka_request_duration_us_count"));
    assert!(
        prom.contains("lake_broker_kafka_api_responses_total{api=\"Fetch\",error_code=\"0\"} 1")
    );
    assert_eq!(metrics.slow.slow_total(), 0);
}

#[test]
fn disable_all_skips_tickers_and_histograms() {
    let metrics = BrokerMetrics::default();
    metrics.set_level(StatsLevel::DisableAll);
    metrics.add_ticker(&metrics.produce_requests_total, 1);
    metrics.record_kafka_request("Fetch", 3, Some(Duration::from_millis(2)));
    let prom = metrics.render_prometheus();
    assert!(!prom.contains("api=\"Fetch\""));
    assert_eq!(
        metrics.kafka_request_errors_total.load(Ordering::Relaxed),
        0
    );
    assert_eq!(metrics.produce_requests_total.load(Ordering::Relaxed), 0);
}
