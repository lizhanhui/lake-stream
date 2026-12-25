CREATE TABLE broker_node (
    broker_id      INT PRIMARY KEY,
    host           VARCHAR(256) NOT NULL,
    kafka_port     SMALLINT UNSIGNED NOT NULL DEFAULT 9092,
    mqtt_port      SMALLINT UNSIGNED NOT NULL DEFAULT 1883,
    mesh_port      SMALLINT UNSIGNED NOT NULL DEFAULT 9093,
    rack           VARCHAR(128) NOT NULL DEFAULT '',
    incarnation_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_heartbeat DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    state          TINYINT UNSIGNED NOT NULL DEFAULT 1,
    INDEX idx_state_hb (state, last_heartbeat)
);

-- broker_node is overwritten on restart. Keep the original death time until
-- no connected session can still need it for a takeover or orphan recovery.
CREATE TABLE broker_incarnation_death (
    broker_id      INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    died_at_ms     BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (broker_id, incarnation_id),
    INDEX idx_death_time (died_at_ms)
);

CREATE TABLE broker_topic (
    topic_id                BINARY(16) PRIMARY KEY,
    topic_name              VARCHAR(249) NOT NULL UNIQUE,
    num_partitions          INT NOT NULL,
    replication_factor      SMALLINT NOT NULL DEFAULT 2,
    storage_class           TINYINT UNSIGNED NOT NULL DEFAULT 1,
    timestamp_type          TINYINT UNSIGNED NOT NULL DEFAULT 1,
    retention_ms            BIGINT NOT NULL DEFAULT 604800000,
    max_message_bytes       INT NOT NULL DEFAULT 1048588,
    mqtt_partition_strategy TINYINT UNSIGNED NOT NULL DEFAULT 0,
    state                   TINYINT UNSIGNED NOT NULL DEFAULT 1,
    created_at              DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_topic_state (state)
);

CREATE TABLE broker_partition (
    topic_id      BINARY(16) NOT NULL,
    partition_idx INT NOT NULL,
    stream_id     INT UNSIGNED NOT NULL UNIQUE,
    PRIMARY KEY (topic_id, partition_idx),
    CONSTRAINT fk_bp_topic FOREIGN KEY (topic_id)
        REFERENCES broker_topic(topic_id) ON DELETE CASCADE
);

CREATE TABLE broker_binding (
    binding_id       BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    topic_filter     VARCHAR(512) NOT NULL,
    destination_type TINYINT UNSIGNED NOT NULL DEFAULT 1,
    destination_id   BINARY(16) NOT NULL,
    is_default       TINYINT(1) NOT NULL DEFAULT 0,
    created_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uq_binding (topic_filter(255), destination_type, destination_id),
    INDEX idx_dest (destination_type, destination_id)
);

CREATE TABLE broker_consumer_group (
    group_id          VARCHAR(255) PRIMARY KEY,
    state             TINYINT UNSIGNED NOT NULL DEFAULT 0,
    generation_id     INT NOT NULL DEFAULT 0,
    protocol_type     VARCHAR(128) NOT NULL DEFAULT '',
    protocol_name     VARCHAR(128) NOT NULL DEFAULT '',
    leader_id         VARCHAR(255) NOT NULL DEFAULT '',
    coordinator_epoch INT NOT NULL DEFAULT 0,
    updated_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE broker_group_member (
    group_id             VARCHAR(255) NOT NULL,
    member_id            VARCHAR(255) NOT NULL,
    group_instance_id    VARCHAR(255) NULL,
    client_id            VARCHAR(255) NOT NULL DEFAULT '',
    client_host          VARCHAR(255) NOT NULL DEFAULT '',
    session_timeout_ms   INT NOT NULL DEFAULT 30000,
    rebalance_timeout_ms INT NOT NULL DEFAULT 60000,
    subscription_meta    MEDIUMBLOB NULL,
    assignment           MEDIUMBLOB NULL,
    PRIMARY KEY (group_id, member_id),
    CONSTRAINT fk_bgm_group FOREIGN KEY (group_id)
        REFERENCES broker_consumer_group(group_id) ON DELETE CASCADE
);

CREATE TABLE broker_committed_offset (
    group_id         VARCHAR(255) NOT NULL,
    topic_id         BINARY(16) NOT NULL,
    partition_idx    INT NOT NULL,
    committed_offset BIGINT NOT NULL,
    leader_epoch     INT NOT NULL DEFAULT -1,
    metadata         VARCHAR(1024) NOT NULL DEFAULT '',
    committed_at     DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (group_id, topic_id, partition_idx),
    INDEX idx_bco_topic (topic_id)
);

CREATE TABLE broker_producer_id_block (
    id               TINYINT UNSIGNED PRIMARY KEY,
    next_producer_id BIGINT NOT NULL
);

INSERT INTO broker_producer_id_block (id, next_producer_id) VALUES (1, 1000);

CREATE TABLE broker_atg_node (
    node_id             BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    namespace_root      TINYINT UNSIGNED NOT NULL,
    depth               SMALLINT UNSIGNED NOT NULL,
    exact_child_count   INT UNSIGNED NOT NULL DEFAULT 0,
    is_generalized      TINYINT(1) NOT NULL DEFAULT 0,
    updated_at          DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE broker_atg_branch (
    atg_epoch       BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    parent_node_id  BIGINT UNSIGNED NOT NULL,
    branch_kind     TINYINT UNSIGNED NOT NULL,
    segment         VARBINARY(512) NOT NULL,
    child_node_id   BIGINT UNSIGNED NOT NULL,
    UNIQUE KEY uk_atg_branch (parent_node_id, branch_kind, segment),
    KEY idx_atg_epoch (atg_epoch)
);

CREATE TABLE broker_atg_stream (
    route_hash      BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    stream_id       INT UNSIGNED NOT NULL UNIQUE,
    route_pattern   VARCHAR(512) NOT NULL DEFAULT '',
    created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);

CREATE TABLE broker_sub_route (
    broker_id      INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    topic_filter   VARBINARY(512) NOT NULL,
    PRIMARY KEY (broker_id, incarnation_id, topic_filter)
);

CREATE TABLE broker_shared_sub_route (
    broker_id      INT NOT NULL,
    incarnation_id BIGINT UNSIGNED NOT NULL,
    share_group    VARBINARY(255) NOT NULL,
    topic_filter   VARBINARY(512) NOT NULL,
    local_members  INT UNSIGNED NOT NULL,
    PRIMARY KEY (broker_id, incarnation_id, share_group, topic_filter)
);

CREATE TABLE broker_mqtt_session (
    client_id          VARBINARY(255) NOT NULL PRIMARY KEY,
    session_epoch      BIGINT UNSIGNED NOT NULL,
    broker_id          INT NOT NULL,
    incarnation_id     BIGINT UNSIGNED NOT NULL,
    conn_id            BIGINT UNSIGNED NOT NULL,
    connected          TINYINT(1) NOT NULL DEFAULT 1,
    expiry_secs        INT UNSIGNED NOT NULL DEFAULT 0,
    disconnected_at_ms BIGINT UNSIGNED NOT NULL DEFAULT 0,
    expires_at_ms      BIGINT UNSIGNED NULL,
    active_will_id     BINARY(16) NULL,
    INDEX idx_mqtt_sess_broker (broker_id, incarnation_id, connected),
    INDEX idx_mqtt_sess_expires (connected, expires_at_ms)
);

CREATE TABLE broker_mqtt_subscription (
    client_id           VARBINARY(255) NOT NULL,
    topic_filter        VARBINARY(512) NOT NULL,
    max_qos             TINYINT UNSIGNED NOT NULL,
    no_local            TINYINT(1) NOT NULL DEFAULT 0,
    retain_as_published TINYINT(1) NOT NULL DEFAULT 0,
    retain_handling     TINYINT UNSIGNED NOT NULL DEFAULT 0,
    sub_id              INT UNSIGNED NULL,
    subscribed_at_ms    BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, topic_filter),
    CONSTRAINT fk_mqtt_sub_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

CREATE TABLE broker_mqtt_cursor (
    client_id     VARBINARY(255) NOT NULL,
    stream_id     INT UNSIGNED NOT NULL,
    ack_offset    BIGINT UNSIGNED NOT NULL,
    updated_at_ms BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, stream_id),
    CONSTRAINT fk_mqtt_cur_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

CREATE TABLE broker_mqtt_filter_floor (
    client_id     VARBINARY(255) NOT NULL,
    topic_filter  VARBINARY(512) NOT NULL,
    stream_id     INT UNSIGNED NOT NULL,
    ack_offset    BIGINT UNSIGNED NOT NULL,
    updated_at_ms BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (client_id, topic_filter, stream_id),
    CONSTRAINT fk_mqtt_floor_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

CREATE TABLE broker_mqtt_inflight (
    client_id     VARBINARY(255) NOT NULL,
    packet_id     SMALLINT UNSIGNED NOT NULL,
    step          TINYINT UNSIGNED NOT NULL,
    qos           TINYINT UNSIGNED NOT NULL,
    retain        TINYINT(1) NOT NULL DEFAULT 0,
    topic         VARBINARY(512) NOT NULL,
    stream_id     INT UNSIGNED NULL,
    stream_offset BIGINT UNSIGNED NOT NULL DEFAULT 0,
    metadata_blob MEDIUMBLOB NOT NULL,
    sub_ids_blob  BLOB NOT NULL,
    payload       LONGBLOB NOT NULL,
    PRIMARY KEY (client_id, packet_id),
    CONSTRAINT fk_mqtt_inf_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

CREATE TABLE broker_mqtt_qos2_in (
    client_id           VARBINARY(255) NOT NULL,
    packet_id           SMALLINT UNSIGNED NOT NULL,
    stream_id           INT UNSIGNED NOT NULL DEFAULT 0,
    stream_offset       BIGINT UNSIGNED NOT NULL DEFAULT 0,
    session_epoch       BIGINT UNSIGNED NOT NULL,
    stage               TINYINT UNSIGNED NOT NULL DEFAULT 0,
    retain_op_id        BINARY(16) NULL,
    retain_timestamp_ms BIGINT UNSIGNED NULL,
    retain_observed_rev BIGINT UNSIGNED NULL,
    PRIMARY KEY (client_id, packet_id),
    CONSTRAINT fk_mqtt_q2_session FOREIGN KEY (client_id)
        REFERENCES broker_mqtt_session(client_id) ON DELETE CASCADE
);

-- Released work must survive session expiry and ClientID reuse. The body and
-- dispatch checkpoints live exclusively in broker-kv, keyed by this UUID.
CREATE TABLE broker_mqtt_will_work (
    will_id          BINARY(16) NOT NULL PRIMARY KEY,
    client_id        VARBINARY(255) NOT NULL,
    session_epoch    BIGINT UNSIGNED NULL,
    state            TINYINT UNSIGNED NOT NULL,
    delay_secs       INT UNSIGNED NOT NULL,
    created_at_ms    BIGINT UNSIGNED NOT NULL,
    closed_at_ms     BIGINT UNSIGNED NULL,
    due_at_ms        BIGINT UNSIGNED NULL,
    next_wake_ms     BIGINT UNSIGNED NULL,
    retry_count      INT UNSIGNED NOT NULL DEFAULT 0,
    work_version     BIGINT UNSIGNED NOT NULL DEFAULT 1,
    INDEX idx_will_wake (state, next_wake_ms, will_id),
    INDEX idx_will_client (client_id, will_id)
);

CREATE TABLE broker_mqtt_share_cursor (
    share_group   VARBINARY(255) NOT NULL,
    topic_filter  VARBINARY(512) NOT NULL,
    stream_id     INT UNSIGNED NOT NULL,
    ack_offset    BIGINT UNSIGNED NOT NULL,
    updated_at_ms BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (share_group, topic_filter, stream_id)
);
