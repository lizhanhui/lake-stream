//! Shared KV routing and embedded partition server lifecycle.

mod config;
mod runtime;
mod supervisor;

pub use config::{
    DEFAULT_PARTITION_CONCURRENCY, DEFAULT_PARTITION_KEEPALIVE_MS,
    DEFAULT_PARTITION_L0_FLUSH_INTERVAL_SECS, DEFAULT_PARTITION_MAX_IN_FLIGHT,
    DEFAULT_PARTITION_REPLICATION_FACTOR, DEFAULT_PARTITION_TIMEOUT_MS, PartitionConfig,
};
pub use runtime::PartitionRuntime;

#[cfg(test)]
mod tests {
    use partition_server::WalStorageClass;
    use tokio::net::TcpListener;

    use super::*;
    use crate::config::BrokerConfig;

    #[tokio::test]
    async fn missing_partition_config_fails_before_side_effects() {
        let config = BrokerConfig::default();
        assert!(PartitionRuntime::prepare(&config, None).await.is_err());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert!(
            PartitionRuntime::prepare(&config, Some(listener))
                .await
                .is_err()
        );
    }

    #[test]
    fn partition_config_defaults_to_durable_journal_s3_rf3() {
        let cfg = PartitionConfig::default();
        assert_eq!(cfg.storage_class, WalStorageClass::JournalS3);
        assert_eq!(cfg.replication_factor, 3);
        assert_eq!(cfg.timeout_ms, DEFAULT_PARTITION_TIMEOUT_MS);
        assert_eq!(cfg.port, 0);
        assert!(cfg.validate(true).is_err());
    }

    #[test]
    fn offload_table_durability_matches_policy_and_preserves_sqs_and_mqtt_rules() {
        use partition_client::broker::BrokerPolicy;
        use supervisor::check_table_durability;

        let prod = BrokerPolicy::default(); // offload_dev_rf = 0, routes = 2, payloads = 3
        // Production rejects RF < 3 and S3-only for both offload tables.
        assert!(check_table_durability(2, 1, &prod, WalStorageClass::JournalS3, 2).is_err());
        assert!(check_table_durability(3, 1, &prod, WalStorageClass::JournalS3, 1).is_err());
        assert!(check_table_durability(2, 1, &prod, WalStorageClass::S3, 3).is_err());
        assert!(check_table_durability(2, 1, &prod, WalStorageClass::JournalS3, 3).is_ok());
        assert!(check_table_durability(3, 1, &prod, WalStorageClass::JournalS3, 3).is_ok());

        // Isolated dev opt-in (`offload_dev_rf = 1`) permits ONLY exact RF=1 JournalS3 on tables 2 & 3.
        let dev1 = BrokerPolicy {
            offload_dev_rf: 1,
            ..BrokerPolicy::default()
        };
        assert!(check_table_durability(2, 1, &dev1, WalStorageClass::JournalS3, 1).is_ok());
        assert!(check_table_durability(3, 1, &dev1, WalStorageClass::JournalS3, 1).is_ok());
        assert!(check_table_durability(2, 1, &dev1, WalStorageClass::JournalS3, 2).is_err());
        assert!(check_table_durability(2, 1, &dev1, WalStorageClass::S3, 1).is_err());
        // SQS table 20 still requires RF >= 3 even under offload_dev_rf = 1!
        assert!(check_table_durability(20, 1, &dev1, WalStorageClass::JournalS3, 1).is_err());
        assert!(check_table_durability(20, 1, &dev1, WalStorageClass::JournalS3, 3).is_ok());
        // Original MQTT table 1 remains allowed with RF = 1.
        assert!(check_table_durability(1, 1, &dev1, WalStorageClass::JournalS3, 1).is_ok());
    }
}
