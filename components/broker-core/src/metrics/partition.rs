use std::fmt::Write as _;

/// Render partition client routing and embedded PartitionServer / per-shard metrics in
/// Prometheus exposition format. Uses only low-cardinality IDs (`partition_id`, `table_id`,
/// `route`), never raw topic labels.
pub fn append_partition_prometheus(
    out: &mut String,
    router: Option<partition_client::RouterMetricsSnapshot>,
    server: Option<&partition_server::ServerMetricsSnapshot>,
) {
    if let Some(r) = router {
        let _ = writeln!(out, "# TYPE lake_partition_client_requests_total counter");
        let _ = writeln!(
            out,
            "lake_partition_client_requests_total{{route=\"local\"}} {}",
            r.local_requests_total
        );
        let _ = writeln!(
            out,
            "lake_partition_client_requests_total{{route=\"remote\"}} {}",
            r.remote_requests_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_partition_client_pm_map_refreshes_total counter"
        );
        let _ = writeln!(
            out,
            "lake_partition_client_pm_map_refreshes_total {}",
            r.pm_map_refreshes_total
        );
        let _ = writeln!(out, "# TYPE lake_partition_client_retries_total counter");
        let _ = writeln!(
            out,
            "lake_partition_client_retries_total {}",
            r.retries_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_partition_client_stale_route_retries_total counter"
        );
        let _ = writeln!(
            out,
            "lake_partition_client_stale_route_retries_total {}",
            r.stale_route_retries_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_partition_client_overloaded_retries_total counter"
        );
        let _ = writeln!(
            out,
            "lake_partition_client_overloaded_retries_total {}",
            r.overloaded_retries_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_partition_client_unknown_outcome_total counter"
        );
        let _ = writeln!(
            out,
            "lake_partition_client_unknown_outcome_total {}",
            r.unknown_outcome_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_partition_client_unavailable_total counter"
        );
        let _ = writeln!(
            out,
            "lake_partition_client_unavailable_total {}",
            r.unavailable_total
        );
        let _ = writeln!(out, "# TYPE lake_partition_client_scan_pages_total counter");
        let _ = writeln!(
            out,
            "lake_partition_client_scan_pages_total {}",
            r.scan_pages_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_partition_client_scan_range_fanout_total counter"
        );
        let _ = writeln!(
            out,
            "lake_partition_client_scan_range_fanout_total {}",
            r.scan_range_fanout_total
        );
    }

    if let Some(s) = server {
        let _ = writeln!(out, "# TYPE lake_ps_hosted_ranges gauge");
        let _ = writeln!(out, "lake_ps_hosted_ranges {}", s.hosted_ranges);
        let _ = writeln!(out, "# TYPE lake_ps_active_rpc_tasks gauge");
        let _ = writeln!(out, "lake_ps_active_rpc_tasks {}", s.active_rpc_tasks);
        let _ = writeln!(out, "# TYPE lake_ps_ownership_activations_total counter");
        let _ = writeln!(
            out,
            "lake_ps_ownership_activations_total {}",
            s.ownership_activations_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_ownership_retirements_total counter");
        let _ = writeln!(
            out,
            "lake_ps_ownership_retirements_total {}",
            s.ownership_retirements_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_stale_route_rejections_total counter");
        let _ = writeln!(
            out,
            "lake_ps_stale_route_rejections_total {}",
            s.stale_route_rejections_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_deadline_rejections_total counter");
        let _ = writeln!(
            out,
            "lake_ps_deadline_rejections_total {}",
            s.deadline_rejections_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_throttled_overloaded_total counter");
        let _ = writeln!(
            out,
            "lake_ps_throttled_overloaded_total {}",
            s.throttled_overloaded_total
        );
        if !s.shards.is_empty() {
            let _ = writeln!(out, "# TYPE lake_ps_shard_reads_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_reads_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.reads_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_writes_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_writes_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.writes_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_conflicts_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_conflicts_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.conflicts_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_pending_queue_bytes gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_pending_queue_bytes{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.pending_queue_bytes
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_await_durable_us_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_await_durable_us_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.await_durable_us_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_await_durable_count counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_await_durable_count{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.await_durable_count
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_await_durable_max_us gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_await_durable_max_us{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.await_durable_max_us
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_recovery_duration_ms gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_recovery_duration_ms{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.recovery_duration_ms
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_recovery_wal_committed_end gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_recovery_wal_committed_end{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.recovery_wal_committed_end
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_l0_flushes_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_l0_flushes_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.l0_flushes_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_revision gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_revision{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.current_revision
                );
            }
        }
    }
}
