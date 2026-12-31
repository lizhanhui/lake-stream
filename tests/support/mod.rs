//! Shared helpers for integration tests.

#![allow(dead_code)]

use std::time::Duration;

use broker_core::BrokerContext;
use stream_manager::metadata::MetadataStore;
use tokio::time::{Instant, sleep};

/// PM can publish a route before the owner has read it back and activated its grant.
pub async fn wait_for_grants(ctx: &BrokerContext, expected: &[(u64, u64)]) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let active = ctx.hosted_status();
        if expected.iter().all(|grant| active.contains(grant)) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "broker {} waiting for grants {expected:?}, active: {active:?}",
            ctx.config.broker_id
        );
        sleep(Duration::from_millis(50)).await;
    }
}

pub async fn wait_for_initial_grants(
    ctx: &BrokerContext,
    broker_idx: usize,
    assignments: &[(u64, usize)],
) {
    let expected: Vec<_> = assignments
        .iter()
        .filter(|&&(_, owner)| owner == broker_idx)
        .map(|&(id, _)| (id, 1))
        .collect();
    wait_for_grants(ctx, &expected).await;
}

/// Initialize logging via `logforth`, respecting `RUST_LOG` with fallback to `default_level`.
pub fn init_logging(default_level: &str) {
    lake_stream::telemetry::init_logging(default_level);
}

/// Drop all Lake Stream metadata tables and re-apply migrations for a clean slate.
///
/// Returns a connected [`MetadataStore`] ready for assertions.
pub async fn clean_database(mysql_url: &str) -> MetadataStore {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(mysql_url)
        .await
        .expect("failed to connect to MySQL for cleanup");
    for table in &[
        "broker_mqtt_share_cursor",
        "broker_mqtt_will_work",
        "broker_mqtt_purge_work",
        "broker_mqtt_session_index",
        // Drop any legacy pre-M6a session/child/Will tables left over from older branches.
        "broker_mqtt_will",
        "broker_mqtt_qos2_in",
        "broker_mqtt_inflight",
        "broker_mqtt_filter_floor",
        "broker_mqtt_cursor",
        "broker_mqtt_subscription",
        "broker_mqtt_session",
        "broker_shared_sub_route",
        "broker_sub_route",
        "broker_atg_stream",
        "broker_atg_branch",
        "broker_atg_node",
        "broker_producer_id_block",
        "broker_committed_offset",
        "broker_group_member",
        "broker_consumer_group",
        "broker_binding",
        "broker_partition",
        "broker_topic",
        "broker_incarnation_death",
        "broker_node",
        "broker_schema_history",
        "stream_replica",
        "epoch_transition_event",
        "epoch_transition",
        "extent",
        "stream_sequence",
        "stream",
        "node_metrics",
        "stream_manager_leadership",
        "node",
        "refinery_schema_history",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(&pool)
            .await
            .unwrap_or_else(|e| panic!("drop {table}: {e}"));
    }
    pool.close().await;

    let store = MetadataStore::connect(mysql_url)
        .await
        .expect("connect to MySQL for migration");
    store.migrate().await.expect("database migration failed");
    store
}

/// Poll [`MetadataStore`] until any StreamManager acquires leadership, returning its `node_id`.
pub async fn poll_leader(store: &MetadataStore, timeout: Duration) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(Some(leader)) = store.get_leader().await {
            return leader;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for leadership acquisition");
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Poll [`MetadataStore`] until a specific StreamManager `node_id` holds leadership.
pub async fn poll_leader_is(store: &MetadataStore, expected: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(Some(leader)) = store.get_leader().await
            && leader == expected
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for {expected} to become leader");
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Poll [`MetadataStore`] until at least `expected_count` ExtentNodes are registered as `Alive`.
pub async fn poll_alive_nodes(store: &MetadataStore, expected_count: usize, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(nodes) = store.get_alive_nodes().await
            && nodes.len() >= expected_count
        {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let count = store.get_alive_nodes().await.map(|n| n.len()).unwrap_or(0);
            panic!(
                "timed out waiting for {expected_count} alive ExtentNodes (only {count} registered)"
            );
        }
        sleep(Duration::from_millis(50)).await;
    }
}
