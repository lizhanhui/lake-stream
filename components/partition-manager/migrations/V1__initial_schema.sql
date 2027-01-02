-- Dedicated PM schema. Placement catalog and broker metadata tables coexist without
-- broker writes locking or rewriting `partition_manager.catalog`.
CREATE TABLE IF NOT EXISTS partition_manager (
    singleton TINYINT NOT NULL PRIMARY KEY,
    cluster_id VARBINARY(128) NOT NULL,
    node_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    peer_addr VARCHAR(512) NOT NULL DEFAULT '',
    candidate BINARY(16) NOT NULL,
    term BIGINT UNSIGNED NOT NULL DEFAULT 0,
    lease_until DATETIME(6) NOT NULL DEFAULT '2000-01-01 00:00:00',
    catalog MEDIUMBLOB NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_policy (
    singleton TINYINT NOT NULL PRIMARY KEY,
    namespace_id BINARY(16) NOT NULL,
    broker_ttl_ms BIGINT UNSIGNED NOT NULL,
    atg_thresholds_json VARBINARY(1024) NOT NULL,
    max_clock_error_ms BIGINT UNSIGNED NOT NULL,
    mqtt_routes_table_id INT UNSIGNED NOT NULL DEFAULT 2,
    mqtt_routes_buckets INT UNSIGNED NOT NULL DEFAULT 256,
    kafka_group_payloads_table_id INT UNSIGNED NOT NULL DEFAULT 3,
    kafka_group_payloads_buckets INT UNSIGNED NOT NULL DEFAULT 256,
    offload_dev_rf TINYINT UNSIGNED NOT NULL DEFAULT 0,
    ever_served_mqtt TINYINT(1) NOT NULL DEFAULT 0
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_counters (
    singleton TINYINT NOT NULL PRIMARY KEY,
    time_floor_ms BIGINT UNSIGNED NOT NULL DEFAULT 0,
    replay_floor_ms BIGINT UNSIGNED NOT NULL DEFAULT 0,
    membership_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0,
    kafka_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0,
    next_broker_id INT NOT NULL DEFAULT 1,
    topic_visibility_revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
    bindings_revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
    groups_revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
    atg_head BIGINT UNSIGNED NOT NULL DEFAULT 0,
    next_provision_seq BIGINT UNSIGNED NOT NULL DEFAULT 1,
    next_producer_id BIGINT NOT NULL DEFAULT 1000,
    next_staged_version BIGINT UNSIGNED NOT NULL DEFAULT 2,
    next_binding_id BIGINT UNSIGNED NOT NULL DEFAULT 1
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_receipt (
    request_id BINARY(16) NOT NULL PRIMARY KEY,
    fingerprint BINARY(32) NOT NULL,
    valid_until_ms BIGINT UNSIGNED NOT NULL,
    result_json MEDIUMBLOB NOT NULL,
    INDEX idx_pm_receipt_exp (valid_until_ms)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_node (
    broker_id INT NOT NULL PRIMARY KEY,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    boot_id BINARY(16) NOT NULL,
    host VARBINARY(256) NOT NULL,
    kafka_port SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    mqtt_port SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    mesh_port SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    ps_endpoint VARBINARY(256) NOT NULL DEFAULT '',
    sqs_enabled TINYINT(1) NOT NULL DEFAULT 0,
    rack VARBINARY(128) NOT NULL DEFAULT '',
    state TINYINT UNSIGNED NOT NULL DEFAULT 1,
    last_renewal_ms BIGINT UNSIGNED NOT NULL,
    renewal_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_kafka_join_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0,
    INDEX idx_pm_node_state_renewal (state, last_renewal_ms),
    INDEX idx_pm_node_kafka_join (last_kafka_join_epoch, broker_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_boot (
    boot_id BINARY(16) NOT NULL PRIMARY KEY,
    broker_id INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_incarnation_death (
    broker_id INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    died_at_ms BIGINT UNSIGNED NOT NULL,
    reason TINYINT UNSIGNED NOT NULL,
    route_cleanup_state TINYINT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (broker_id, incarnation_id),
    INDEX idx_pm_death_time (died_at_ms, broker_id, incarnation_id),
    INDEX idx_pm_death_route_cleanup (route_cleanup_state, broker_id, incarnation_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_staged_version (
    kind TINYINT UNSIGNED NOT NULL,
    owner_key VARBINARY(256) NOT NULL,
    staged_version BIGINT UNSIGNED NOT NULL,
    base_version BIGINT UNSIGNED NOT NULL,
    expected_records INT UNSIGNED NOT NULL,
    expected_bytes BIGINT UNSIGNED NOT NULL,
    uploaded_records INT UNSIGNED NOT NULL DEFAULT 0,
    uploaded_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    next_ordinal INT UNSIGNED NOT NULL DEFAULT 0,
    created_at_ms BIGINT UNSIGNED NOT NULL,
    expires_at_ms BIGINT UNSIGNED NOT NULL,
    committed TINYINT(1) NOT NULL DEFAULT 0,
    caller_broker_id INT NOT NULL DEFAULT 0,
    caller_incarnation_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    operation_id BINARY(16) NULL,
    is_create TINYINT(1) NOT NULL DEFAULT 0,
    default_filter VARBINARY(512) NULL,
    claimed TINYINT(1) NOT NULL DEFAULT 0,
    PRIMARY KEY (kind, owner_key, staged_version),
    INDEX idx_pm_stage_exp (expires_at_ms, staged_version)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_staged_part (
    kind TINYINT UNSIGNED NOT NULL,
    owner_key VARBINARY(256) NOT NULL,
    staged_version BIGINT UNSIGNED NOT NULL,
    ordinal INT UNSIGNED NOT NULL,
    records_in_part INT UNSIGNED NOT NULL,
    payload_sha256 BINARY(32) NOT NULL,
    payload MEDIUMBLOB NOT NULL,
    PRIMARY KEY (kind, owner_key, staged_version, ordinal)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_topic (
    topic_id BINARY(16) NOT NULL PRIMARY KEY,
    topic_name VARBINARY(249) NOT NULL,
    active_name VARBINARY(249) NULL UNIQUE,
    state TINYINT UNSIGNED NOT NULL,
    op_id BINARY(16) NOT NULL,
    namespace_id BINARY(16) NOT NULL,
    provision_seq BIGINT UNSIGNED NOT NULL,
    sm_creates_closed TINYINT(1) NOT NULL DEFAULT 0,
    spec_json MEDIUMBLOB NOT NULL,
    mqtt_partition_strategy TINYINT UNSIGNED NOT NULL DEFAULT 0,
    recorded_partitions INT UNSIGNED NOT NULL DEFAULT 0,
    active_bindings_gen BIGINT UNSIGNED NOT NULL DEFAULT 1,
    bindings_version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    topic_version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    retired_at_ms BIGINT UNSIGNED NULL,
    INDEX idx_pm_topic_state (state, topic_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_partition (
    topic_id BINARY(16) NOT NULL,
    partition_idx INT NOT NULL,
    stream_id INT UNSIGNED NOT NULL UNIQUE,
    PRIMARY KEY (topic_id, partition_idx)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_topic_removed_part (
    topic_id BINARY(16) NOT NULL,
    partition_idx INT NOT NULL,
    PRIMARY KEY (topic_id, partition_idx)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_binding (
    destination_type TINYINT UNSIGNED NOT NULL,
    destination_id BINARY(16) NOT NULL,
    bindings_gen BIGINT UNSIGNED NOT NULL,
    topic_filter VARBINARY(512) NOT NULL,
    binding_id BIGINT UNSIGNED NOT NULL,
    is_default TINYINT(1) NOT NULL DEFAULT 0,
    PRIMARY KEY (destination_type, destination_id, bindings_gen, topic_filter),
    INDEX idx_pm_bind_dest (destination_type, destination_id, bindings_gen)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_atg_node (
    node_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    parent_node_id BIGINT UNSIGNED NOT NULL,
    namespace_root TINYINT UNSIGNED NOT NULL,
    depth SMALLINT UNSIGNED NOT NULL,
    exact_child_count INT UNSIGNED NOT NULL DEFAULT 0,
    is_generalized TINYINT(1) NOT NULL DEFAULT 0
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_atg_branch (
    parent_node_id BIGINT UNSIGNED NOT NULL,
    branch_kind TINYINT UNSIGNED NOT NULL,
    segment VARBINARY(512) NOT NULL,
    child_node_id BIGINT UNSIGNED NOT NULL,
    atg_epoch BIGINT UNSIGNED NOT NULL UNIQUE,
    PRIMARY KEY (parent_node_id, branch_kind, segment),
    INDEX idx_pm_atg_epoch (atg_epoch)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_atg_stream (
    route_hash BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    parent_node_id BIGINT UNSIGNED NOT NULL,
    route_pattern VARBINARY(512) NOT NULL,
    spec_json VARBINARY(1024) NOT NULL,
    state TINYINT UNSIGNED NOT NULL,
    stream_id INT UNSIGNED NULL UNIQUE,
    INDEX idx_pm_atg_stream_state (state, route_hash)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_consumer_group (
    group_id VARBINARY(255) NOT NULL PRIMARY KEY,
    visible TINYINT(1) NOT NULL DEFAULT 0,
    state TINYINT UNSIGNED NOT NULL DEFAULT 0,
    generation_id INT NOT NULL DEFAULT 0,
    protocol_type VARBINARY(128) NOT NULL DEFAULT '',
    protocol_name VARBINARY(128) NOT NULL DEFAULT '',
    leader_id VARBINARY(255) NOT NULL DEFAULT '',
    coordinator_broker_id INT NOT NULL DEFAULT 0,
    coordinator_incarnation_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    coordinator_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0,
    checked_kafka_epoch BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_state_version BIGINT UNSIGNED NOT NULL DEFAULT 0,
    group_version BIGINT UNSIGNED NOT NULL DEFAULT 0,
    offset_revision BIGINT UNSIGNED NOT NULL DEFAULT 0,
    highest_persist_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    published_persist_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
    pending_upload_id BINARY(16) NULL,
    manifest_upload_id BINARY(16) NULL,
    manifest_format TINYINT UNSIGNED NOT NULL DEFAULT 0,
    manifest_total_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    manifest_chunk_count INT UNSIGNED NOT NULL DEFAULT 0,
    manifest_sha256 BINARY(32) NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_group_member (
    group_id VARBINARY(255) NOT NULL,
    group_version BIGINT UNSIGNED NOT NULL,
    member_id VARBINARY(255) NOT NULL,
    group_instance_id VARBINARY(255) NULL,
    client_id VARBINARY(255) NOT NULL DEFAULT '',
    client_host VARBINARY(255) NOT NULL DEFAULT '',
    session_timeout_ms INT NOT NULL DEFAULT 30000,
    rebalance_timeout_ms INT NOT NULL DEFAULT 60000,
    sub_meta_present TINYINT(1) NOT NULL DEFAULT 0,
    sub_meta_offset BIGINT UNSIGNED NOT NULL DEFAULT 0,
    sub_meta_len INT UNSIGNED NOT NULL DEFAULT 0,
    assignment_present TINYINT(1) NOT NULL DEFAULT 0,
    assignment_offset BIGINT UNSIGNED NOT NULL DEFAULT 0,
    assignment_len INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id, group_version, member_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_group_retired_upload (
    upload_id BINARY(16) NOT NULL PRIMARY KEY,
    group_id VARBINARY(255) NOT NULL,
    retired_at_ms BIGINT UNSIGNED NOT NULL,
    eligible_after_ms BIGINT UNSIGNED NOT NULL,
    INDEX idx_pm_group_retired_eligible (eligible_after_ms, upload_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS pm_broker_committed_offset (
    group_id VARBINARY(255) NOT NULL,
    topic_id BINARY(16) NOT NULL,
    partition_idx INT NOT NULL,
    committed_offset BIGINT NOT NULL,
    leader_epoch INT NOT NULL DEFAULT -1,
    metadata VARBINARY(1024) NOT NULL DEFAULT '',
    committed_at_ms BIGINT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id, topic_id, partition_idx),
    INDEX idx_pm_offset_topic (topic_id, group_id, partition_idx)
) ENGINE=InnoDB;
