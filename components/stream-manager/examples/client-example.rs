//! End-to-end client example demonstrating the full stream lifecycle with real architecture.
//!
//! This example starts a StreamManager and multiple ExtentNodes as separate background tasks,
//! then walks through the complete stream lifecycle:
//!
//! 1. Start StreamManager (with MySQL metadata + controller manager)
//! 2. Start 3 ExtentNodes that auto-register with StreamManager via heartbeat
//! 3. Create a stream with replication_factor=2 (1 Primary + 1 Secondary)
//! 4. Append records to the primary ExtentNode
//! 5. Read records back
//! 6. Seal extent via StreamManager (concurrent quorum-based seal)
//! 7. Append and read on the new extent after seal
//!
//! **Prerequisites**: MySQL running at `mysql://root:password@tx.dev:3306/metadata`
//! (configurable via `StreamManagerConfig::default()`).
//!
//! Run with:
//! ```sh
//! cargo run --example client-example
//! ```

use std::time::Duration;

use bytes::Bytes;
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{ExtentId, ExtentPolicy, Offset, StorageClass};
use log::info;
use sqlx::mysql::MySqlPoolOptions;

/// Drop all tables for a clean slate (development phase: always start from scratch).
async fn clean_database(mysql_url: &str) {
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect(mysql_url)
        .await
        .expect("failed to connect to MySQL for cleanup");
    for table in &[
        "topic_create_fence",
        "epoch_transition_event",
        "epoch_transition",
        "stream_replica",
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
}

#[tokio::main]
async fn main() {
    // Initialize logging and optional OTLP tracing (e.g. OTEL_EXPORTER_OTLP_TRACES_ENDPOINT).
    // Override log level via RUST_LOG env var, e.g. RUST_LOG=debug or RUST_LOG=stream_manager=debug,extent_node=trace.
    telemetry::init_telemetry("client-example", "info", "");

    info!("=== Lake Stream Client Example ===");

    // ── 1. Clean database ──
    let stream_manager_config = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        ..StreamManagerConfig::default()
    };
    clean_database(&stream_manager_config.mysql_url()).await;
    info!("[1] Database cleaned");

    // ── 2. Start StreamManager with port 0 (OS-assigned) ──
    let stream_manager = stream_manager::StreamManager::start(stream_manager_config).await;
    let stream_manager_addr = stream_manager.addr();
    info!("[2] StreamManager started on {stream_manager_addr}");

    // ── 3. Start 3 ExtentNodes with port 0, pointing to StreamManager ──
    let mut extent_nodes = Vec::new();
    for i in 0..3 {
        let extent_node_config = ExtentNodeConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            stream_manager_addrs: vec![stream_manager_addr.to_string()],
            ..Default::default()
        };
        let node = extent_node::ExtentNode::start(extent_node_config).await;
        info!("    ExtentNode {} started on {}", i + 1, node.addr());
        extent_nodes.push(node);
    }

    // Wait for ExtentNodes to connect and register via heartbeat.
    // The Connect happens immediately on startup; we just need to give
    // the background tasks time to complete the TCP handshake + Connect.
    info!("[3] Waiting for ExtentNodes to register with StreamManager...");
    tokio::time::sleep(Duration::from_secs(3)).await;
    info!("    Registration complete");

    // ── 5. Create stream with replication_factor=2 ──
    let stream_manager_client = StreamClient::connect(
        &stream_manager_addr.to_string(),
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .expect("failed to connect to StreamManager");

    let stream_id = stream_manager_client
        .create_stream(
            "example-stream",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                min_capacity: 8 * 1024 * 1024,
                max_capacity: 256 * 1024 * 1024,
                cache: 4,
                scale_factor: 2,
                enable_extent_pool: false,
            },
        )
        .await
        .expect("failed to create stream");
    let (extent_id, initial_epoch, primary_addr) = stream_manager_client
        .wait_stream_ready(stream_id, stream_manager_client.request_timeout())
        .await
        .expect("stream failed to become ready");

    info!(
        "[4] Created stream \"example-stream\" (replication_factor=2): stream_id={}, extent_id={}, primary={primary_addr}",
        stream_id, extent_id
    );

    // ── 6. Append records to the primary ExtentNode ──
    let extent_node_client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .expect("failed to connect to primary ExtentNode");

    let messages: Vec<String> = (0..5).map(|i| format!("Hello, Lake Stream #{i}")).collect();

    info!("[5] Appending {} messages to stream...", messages.len());
    for msg in &messages {
        let offset = extent_node_client
            .append(stream_id, initial_epoch, Bytes::from(msg.clone()))
            .await
            .expect("append failed");
        info!("    Appended \"{}\" at offset {}", msg, offset.offset.0);
    }

    // ── 7. Query max offset ──
    let max_offset = extent_node_client
        .query_offset(stream_id)
        .await
        .expect("query_offset failed");
    info!("[6] Max offset on ExtentNode: {}", max_offset.0);

    // ── 8. Read all messages back ──
    let read_messages = extent_node_client
        .read(stream_id, extent_id, Offset(0), messages.len() as u16)
        .await
        .expect("read failed");

    info!("[7] Read {} messages from Offset(0):", read_messages.len());
    for (i, msg) in read_messages.iter().enumerate() {
        info!("    [{i}] {}", String::from_utf8_lossy(&msg.payload));
    }

    // Verify contents match.
    assert_eq!(read_messages.len(), messages.len());
    for (original, read) in messages.iter().zip(read_messages.iter()) {
        assert_eq!(original.as_bytes(), &read.payload[..]);
    }
    info!("    (verified: all messages match)");

    // ── 9. Seal extent via StreamManager (epoch-based seal) ──
    let (new_epoch, new_primary_addr) = stream_manager_client
        .seal(stream_id, initial_epoch)
        .await
        .expect("seal failed");
    let sealed_count = messages.len() as u32;

    // Discover the new extent_id from describe_stream.
    let post_seal_extents = stream_manager_client
        .describe_stream(stream_id, 1, stream_manager_client.request_timeout())
        .await
        .expect("describe_stream after seal");
    let new_extent_id = ExtentId(post_seal_extents[0].extent_id);

    info!(
        "[8] Sealed extent {:?} (messages={sealed_count})",
        extent_id
    );
    info!("    New epoch={new_epoch}, extent_id={new_extent_id:?}, primary={new_primary_addr}");

    // ── 10. Append more records to the new extent ──
    let extent_node_client_2 = StreamClient::connect(
        &new_primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .expect("failed to connect to ExtentNode for new extent");

    let new_messages: Vec<String> = (0..3).map(|i| format!("After seal #{i}")).collect();

    info!(
        "[9] Appending {} messages to new extent...",
        new_messages.len()
    );
    for msg in &new_messages {
        let offset = extent_node_client_2
            .append(stream_id, new_epoch, Bytes::from(msg.clone()))
            .await
            .expect("append after seal failed");
        info!("    Appended \"{}\" at offset {}", msg, offset.offset.0);
    }

    // ── 11. Read from new extent ──
    let start_offset = sealed_count as u64; // new extent starts after sealed messages
    let read_new = extent_node_client_2
        .read(
            stream_id,
            new_extent_id,
            Offset(start_offset),
            new_messages.len() as u16,
        )
        .await
        .expect("read after seal failed");

    info!(
        "[10] Read {} messages from Offset({start_offset}):",
        read_new.len()
    );
    for (i, msg) in read_new.iter().enumerate() {
        info!(
            "    [{}] {}",
            start_offset as usize + i,
            String::from_utf8_lossy(&msg.payload)
        );
    }

    // Verify.
    assert_eq!(read_new.len(), new_messages.len());
    for (original, read) in new_messages.iter().zip(read_new.iter()) {
        assert_eq!(original.as_bytes(), &read.payload[..]);
    }
    info!("    (verified: all messages match)");

    // ── 12. Seal the second extent ──
    let (final_epoch, final_addr) = stream_manager_client
        .seal(stream_id, new_epoch)
        .await
        .expect("second seal failed");

    // Query total offset from StreamManager.
    let total_offset = stream_manager_client
        .query_offset(stream_id)
        .await
        .expect("query_offset on StreamManager failed");

    info!(
        "[11] Sealed extent {:?} -> new epoch={final_epoch}, primary={final_addr}",
        new_extent_id
    );
    info!(
        "     Total stream offset (from StreamManager): {}",
        total_offset.0
    );

    assert_eq!(
        total_offset,
        Offset(sealed_count as u64 + new_messages.len() as u64)
    );

    info!(
        "=== Success: created stream (replication_factor=2), appended {}, sealed twice, verified reads ===",
        sealed_count as u64 + new_messages.len() as u64
    );

    // ── 13. Graceful shutdown ──
    info!("[12] Shutting down...");
    for node in extent_nodes {
        node.stop().await;
    }
    stream_manager.stop().await;
    info!("     All components stopped");
    telemetry::shutdown_telemetry();
}
