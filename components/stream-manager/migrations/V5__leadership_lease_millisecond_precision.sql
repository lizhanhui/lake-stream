-- Upgrade stream_manager_leadership.lease_until to millisecond precision DATETIME(3)
-- so all timestamp writes and comparisons across MetadataStore consistently use NOW(3).
ALTER TABLE stream_manager_leadership
    MODIFY COLUMN lease_until DATETIME(3) NOT NULL DEFAULT '2000-01-01 00:00:00.000';
