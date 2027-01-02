CREATE TABLE stream (
    stream_id            INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    stream_name          VARCHAR(512) NOT NULL UNIQUE,
    replication_factor   TINYINT UNSIGNED NOT NULL DEFAULT 2,
    min_extent_capacity  INT NOT NULL DEFAULT 8388608,
    max_extent_capacity  INT NOT NULL DEFAULT 268435456,
    extent_growth_factor TINYINT UNSIGNED NOT NULL DEFAULT 2,
    cache_extents        SMALLINT UNSIGNED NOT NULL DEFAULT 4,
    enable_extent_pool   TINYINT UNSIGNED NOT NULL DEFAULT 0,
    storage_class        TINYINT UNSIGNED NOT NULL DEFAULT 1,
    timestamp_type       TINYINT UNSIGNED NOT NULL DEFAULT 0,
    epoch                INT NOT NULL DEFAULT 0,
    trim_offset          BIGINT UNSIGNED NOT NULL DEFAULT 0,
    producer_state       MEDIUMBLOB NULL,
    writer_token         BIGINT UNSIGNED NOT NULL DEFAULT 0,
    wal_data_loss        TINYINT UNSIGNED NOT NULL DEFAULT 0,
    last_fenced_prev_epoch   INT UNSIGNED NOT NULL DEFAULT 0,
    last_fenced_sealed_epoch INT UNSIGNED NOT NULL DEFAULT 0,
    last_fenced_committed_end BIGINT UNSIGNED NOT NULL DEFAULT 0,
    topic_namespace_id       BINARY(16) NULL,
    topic_provision_seq      BIGINT UNSIGNED NOT NULL DEFAULT 0,
    created_at           DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    updated_at           DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE topic_create_fence (
    namespace_id   BINARY(16) NOT NULL PRIMARY KEY,
    closed_prefix  BIGINT UNSIGNED NOT NULL DEFAULT 0,
    intervals_json MEDIUMBLOB NOT NULL
);

CREATE TABLE stream_replica (
    stream_id        INT UNSIGNED NOT NULL,
    epoch            INT NOT NULL,
    node_addr        VARCHAR(256) NOT NULL,
    role             TINYINT NOT NULL DEFAULT 0,
    node_incarnation BIGINT UNSIGNED NOT NULL DEFAULT 0,
    created_at       DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    updated_at       DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (stream_id, epoch, node_addr),
    INDEX idx_node (node_addr)
);

CREATE TABLE extent (
    stream_id      INT UNSIGNED NOT NULL,
    epoch          INT NOT NULL DEFAULT 1,
    extent_id      INT NOT NULL,
    start_offset   BIGINT NOT NULL,
    end_offset     BIGINT NOT NULL DEFAULT 0,
    first_timestamp BIGINT UNSIGNED NOT NULL DEFAULT 0,
    max_timestamp  BIGINT UNSIGNED NOT NULL DEFAULT 0,
    state          TINYINT NOT NULL DEFAULT 1,
    s3_key         VARCHAR(1024),
    created_at     DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    immutable_at   DATETIME(3) NULL,
    flushed_at     DATETIME(3) NULL,
    PRIMARY KEY (stream_id, extent_id),
    INDEX idx_stream_state (stream_id, state),
    INDEX idx_state_immutable_at (state, immutable_at),
    INDEX idx_state_flushed_at (state, flushed_at),
    INDEX idx_stream_end_offset (stream_id, end_offset),
    INDEX idx_stream_state_max_ts (stream_id, state, max_timestamp)
);

CREATE TABLE stream_sequence (
    stream_id      BIGINT PRIMARY KEY,
    next_extent_id INT NOT NULL DEFAULT 0,
    created_at     DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    updated_at     DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

CREATE TABLE node (
    node_id               VARCHAR(256) PRIMARY KEY,
    addr                  VARCHAR(256) NOT NULL,
    heartbeat_interval_ms INT NOT NULL DEFAULT 5000,
    last_heartbeat        DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    state                 TINYINT NOT NULL DEFAULT 1,
    drain_mode            TINYINT UNSIGNED NULL DEFAULT NULL,
    availability_zone     VARCHAR(128) NOT NULL DEFAULT '',
    placement_group       VARCHAR(128) NOT NULL DEFAULT '',
    incarnation_id        BIGINT UNSIGNED NOT NULL DEFAULT 0,
    journal_enabled       TINYINT UNSIGNED NOT NULL DEFAULT 0,
    INDEX idx_node_addr (addr)
);

CREATE TABLE node_metrics (
    node_id                VARCHAR(256) PRIMARY KEY,
    available_memory_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    total_memory_bytes     BIGINT UNSIGNED NOT NULL DEFAULT 0,
    appends_per_sec        INT UNSIGNED NOT NULL DEFAULT 0,
    active_extent_count    INT UNSIGNED NOT NULL DEFAULT 0,
    bytes_written_per_sec  BIGINT UNSIGNED NOT NULL DEFAULT 0,
    updated_at             DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

-- Explicit persisted state machine for epoch transitions (replaces the former
-- extent.primary_ready / extent.commit_pending / stream.epoch_sealed bits).
-- kind: 0=Advance (includes initial creation), 1=SealOnly (epoch sealed in place).
-- activation_state: 0=NotApplicable, 1=Pending, 2=Ready, 3=Superseded.
-- phase2_state: 0=NotApplicable, 1=Pending, 2=Committed.
-- A transition is terminal iff activation_state IN (0, 2, 3)
-- AND phase2_state IN (0, 2).
-- activation_version/phase2_version guard the two axes independently;
-- `version` is their sum, for display.
CREATE TABLE epoch_transition (
    id                 BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    stream_id          INT UNSIGNED NOT NULL,
    epoch              INT NOT NULL,
    kind               TINYINT UNSIGNED NOT NULL DEFAULT 0,
    prev_extent_id     BIGINT NULL,
    prev_start_offset  BIGINT UNSIGNED NULL,
    prev_end_offset    BIGINT UNSIGNED NULL,
    new_extent_id      BIGINT NULL,
    activation_state   TINYINT UNSIGNED NOT NULL DEFAULT 1,
    phase2_state       TINYINT UNSIGNED NOT NULL DEFAULT 1,
    register_attempts  INT UNSIGNED NOT NULL DEFAULT 0,
    phase2_attempts    INT UNSIGNED NOT NULL DEFAULT 0,
    last_error         VARCHAR(1024) NULL,
    owner              VARCHAR(256) NULL,
    version            INT UNSIGNED NOT NULL DEFAULT 0,
    activation_version INT UNSIGNED NOT NULL DEFAULT 0,
    phase2_version     INT UNSIGNED NOT NULL DEFAULT 0,
    lease_updated_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    created_at         DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    updated_at         DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uq_stream_epoch_kind (stream_id, epoch, kind),
    INDEX idx_sweep (activation_state, phase2_state, updated_at)
);

-- Append-only per-transition timeline for diagnosis (one row per CAS transition,
-- written in the same transaction as the state change).
-- axis: 0=Activation, 1=Phase2.
CREATE TABLE epoch_transition_event (
    id         BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    stream_id  INT UNSIGNED NOT NULL,
    epoch      INT NOT NULL,
    kind       TINYINT UNSIGNED NOT NULL DEFAULT 0,
    axis       TINYINT UNSIGNED NOT NULL DEFAULT 0,
    from_state TINYINT UNSIGNED NOT NULL DEFAULT 0,
    to_state   TINYINT UNSIGNED NOT NULL DEFAULT 0,
    reason     VARCHAR(512) NULL,
    actor      VARCHAR(256) NULL,
    created_at DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_stream_epoch_kind (stream_id, epoch, kind)
);

CREATE TABLE stream_manager_leadership (
    id                  INT PRIMARY KEY DEFAULT 1,
    node_id             VARCHAR(256) NOT NULL DEFAULT '',
    peer_addr           VARCHAR(256) NOT NULL DEFAULT '',
    generation          BIGINT UNSIGNED NOT NULL DEFAULT 0,
    schedule_attempt_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    schedule_intent     BLOB NULL,
    lease_until         DATETIME(3) NOT NULL DEFAULT '2000-01-01 00:00:00.000'
);

INSERT INTO stream_manager_leadership (id, node_id, peer_addr, lease_until)
    VALUES (1, '', '', '2000-01-01 00:00:00.000');
