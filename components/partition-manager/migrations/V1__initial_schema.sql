-- Use a dedicated PM schema. The bounded static catalog and its receipts commit together.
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
