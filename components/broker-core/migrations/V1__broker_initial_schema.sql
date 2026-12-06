CREATE TABLE broker_node (
    broker_id      INT PRIMARY KEY,
    host           VARCHAR(256) NOT NULL,
    kafka_port     SMALLINT UNSIGNED NOT NULL DEFAULT 9092,
    rack           VARCHAR(128) NOT NULL DEFAULT '',
    incarnation_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    last_heartbeat DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    state          TINYINT UNSIGNED NOT NULL DEFAULT 1,
    INDEX idx_state_hb (state, last_heartbeat)
);

CREATE TABLE broker_topic (
    topic_id           BINARY(16) PRIMARY KEY,
    topic_name         VARCHAR(249) NOT NULL UNIQUE,
    num_partitions     INT NOT NULL,
    replication_factor SMALLINT NOT NULL DEFAULT 2,
    storage_class      TINYINT UNSIGNED NOT NULL DEFAULT 0,
    timestamp_type     TINYINT UNSIGNED NOT NULL DEFAULT 1,
    retention_ms       BIGINT NOT NULL DEFAULT 604800000,
    max_message_bytes  INT NOT NULL DEFAULT 1048588,
    state              TINYINT UNSIGNED NOT NULL DEFAULT 1,
    created_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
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
