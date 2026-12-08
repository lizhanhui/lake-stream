CREATE TABLE stream (
    stream_id            INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    stream_name          VARCHAR(512) NOT NULL UNIQUE,
    replication_factor   TINYINT UNSIGNED NOT NULL DEFAULT 2,
    min_extent_capacity  INT NOT NULL DEFAULT 8388608,
    max_extent_capacity  INT NOT NULL DEFAULT 268435456,
    extent_growth_factor TINYINT UNSIGNED NOT NULL DEFAULT 2,
    cache_extents        SMALLINT UNSIGNED NOT NULL DEFAULT 4,
    enable_extent_pool   TINYINT UNSIGNED NOT NULL DEFAULT 0,
    storage_class        TINYINT UNSIGNED NOT NULL DEFAULT 0,
    timestamp_type       TINYINT UNSIGNED NOT NULL DEFAULT 0,
    epoch                INT NOT NULL DEFAULT 1,
    epoch_sealed         TINYINT UNSIGNED NOT NULL DEFAULT 0,
    trim_offset          BIGINT UNSIGNED NOT NULL DEFAULT 0,
    producer_state       MEDIUMBLOB NULL,
    created_at           DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    updated_at           DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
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
    primary_ready  TINYINT UNSIGNED NOT NULL DEFAULT 1,
    commit_pending TINYINT UNSIGNED NOT NULL DEFAULT 0,
    s3_key         VARCHAR(1024),
    created_at     DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3),
    immutable_at   DATETIME(3) NULL,
    flushed_at     DATETIME(3) NULL,
    PRIMARY KEY (stream_id, extent_id),
    INDEX idx_stream_state (stream_id, state),
    INDEX idx_state_immutable_at (state, immutable_at),
    INDEX idx_state_flushed_at (state, flushed_at),
    INDEX idx_state_ready (state, primary_ready),
    INDEX idx_commit_pending (commit_pending),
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
    availability_zone     VARCHAR(128) NOT NULL DEFAULT '',
    placement_group       VARCHAR(128) NOT NULL DEFAULT '',
    incarnation_id        BIGINT UNSIGNED NOT NULL DEFAULT 0,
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

CREATE TABLE stream_manager_leadership (
    id          INT PRIMARY KEY DEFAULT 1,
    node_id     VARCHAR(256) NOT NULL DEFAULT '',
    lease_until DATETIME(3) NOT NULL DEFAULT '2000-01-01 00:00:00.000'
);

INSERT INTO stream_manager_leadership (id, node_id, lease_until)
    VALUES (1, '', '2000-01-01 00:00:00.000');
