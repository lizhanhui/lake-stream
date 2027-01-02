use common::config::{PartitionRangeConfig, PartitionTableConfig, PartitionWalClass};

use super::{Cluster, MQTT_RANGE, RANGE, TABLE};

impl Cluster {
    pub(crate) fn pm_tables(&self) -> Vec<PartitionTableConfig> {
        vec![
            PartitionTableConfig {
                id: TABLE.0,
                base_url: self.objects("range"),
                storage_class: PartitionWalClass::JournalS3,
                replication_factor: 3,
                ranges: vec![PartitionRangeConfig {
                    id: RANGE.0,
                    lower: None,
                    upper: None,
                }],
            },
            PartitionTableConfig {
                id: 1,
                base_url: self.objects("mqtt"),
                storage_class: PartitionWalClass::JournalS3,
                replication_factor: 3,
                ranges: vec![PartitionRangeConfig {
                    id: MQTT_RANGE.0,
                    lower: None,
                    upper: None,
                }],
            },
        ]
    }

    pub(super) fn pm_tables_toml(&self) -> String {
        format!(
            r#"
[failover]
enabled = true
reconcile_interval_ms = 100
heartbeat_timeout_ms = 1200
grant_expiry_wait_ms = 5500

[broker_metadata]
broker_ttl_ms = 3500

[[tables]]
id = {sqs_table}
base_url = "{range_url}"
storage_class = "journal_s3"
replication_factor = 3
[[tables.ranges]]
id = {sqs_range}

[[tables]]
id = 1
base_url = "{mqtt_url}"
storage_class = "journal_s3"
replication_factor = 3
[[tables.ranges]]
id = {mqtt_range}
"#,
            sqs_table = TABLE.0,
            range_url = self.objects("range"),
            sqs_range = RANGE.0,
            mqtt_url = self.objects("mqtt"),
            mqtt_range = MQTT_RANGE.0,
        )
    }

    pub(super) fn broker_config(&self, index: usize, provision: bool) -> String {
        let ports = &self.ports;
        format!(
            r#"
cluster_id = "{cluster}"
stream_manager_addrs = {sm:?}
bind_ip = "127.0.0.1"
advertise_host = "127.0.0.1"
broker_id = {id}
heartbeat_interval_ms = 400
health_port = {health}
mqtt_port = {mqtt}
kafka_port = {kafka}
default_replication_factor = 3
default_storage_class = 2
[partition]
manager_addrs = {pm:?}
lifecycle_manager_addrs = {pm_lifecycle:?}
port = {ps}
rpc_key_env = "TEST_PS_KEY"
timeout_ms = 5000
replication_factor = 3
max_in_flight = 1
keepalive_ms = 1000
concurrency = 16
l0_flush_interval_secs = 0
storage_class = "journal_s3"
receipt_ttl_ms = 60000
[sqs]
provision = {provision}
enable_fifo = true
enable_dlq = true
listen = "{sqs}"
origin = "{origin}"
region = "us-east-1"
table = 20
tls_cert = "cert.pem"
tls_key = "key.pem"
acknowledge_no_sse = true
receipt_key_env = "TEST_RECEIPT_KEY"
pagination_key_env = "TEST_PAGE_KEY"
[[sqs.identities]]
account = "123456789012"
principal = "sdk-reader"
access_key_env = "LAKE_SQS_ACCESS_KEY_ID"
secret_key_env = "LAKE_SQS_SECRET_ACCESS_KEY"
queue_prefix = "lake-"
actions = ["CreateQueue", "GetQueueUrl", "GetQueueAttributes", "SetQueueAttributes", "ListQueues", "ListDeadLetterSourceQueues", "DeleteQueue", "PurgeQueue", "SendMessage", "ReceiveMessage", "ChangeMessageVisibility", "DeleteMessage", "TagQueue", "ListQueueTags", "UntagQueue"]
"#,
            cluster = self.managers.cluster,
            sm = ports.sm.map(|a| a.to_string()),
            pm = self.managers.endpoints,
            pm_lifecycle = self.managers.lifecycle_endpoints,
            ps = ports.ps[index].port(),
            id = index + 1,
            health = ports.health[index].port(),
            mqtt = ports.mqtt[index].port(),
            kafka = ports.kafka[index].port(),
            sqs = ports.brokers[index],
            origin = self.origin,
        )
    }
}
