use broker_kv::control::{Change, PartitionSpec, Server};
use broker_kv::{RangePartition, TableId};
use uuid::Uuid;

use super::{Cluster, MQTT_RANGE, RANGE, TABLE, execute};

impl Cluster {
    pub(super) fn host_config(server: &Server) -> String {
        format!(
            r#"
[partition.host]
listen = "{}"
replication_factor = 3
max_in_flight = 1
keepalive_ms = 1000
concurrency = 16
l0_flush_interval_secs = 0
storage_class = "journal_s3"
receipt_ttl_ms = 60000
[partition.host.server]
id = {}
incarnation = "{}"
endpoint = "{}"
"#,
            server.endpoint, server.id, server.incarnation, server.endpoint
        )
    }

    pub(super) fn broker_config(&self, index: usize, host: &str, provision: bool) -> String {
        let ports = &self.ports;
        format!(
            r#"
cluster_id = "{cluster}"
stream_manager_addrs = {sm:?}
bind_ip = "127.0.0.1"
advertise_host = "127.0.0.1"
mysql_host = "127.0.0.1"
mysql_port = 3306
broker_id = {id}
heartbeat_interval_ms = 400
broker_ttl_ms = 2500
health_port = {health}
mqtt_port = {mqtt}
kafka_port = {kafka}
default_replication_factor = 3
default_storage_class = 2
[partition]
rpc_key_env = "TEST_PS_KEY"
timeout_ms = 5000
[partition.managers]
cluster = "{cluster}"
endpoints = {pm:?}
{host}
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
            id = index + 1,
            health = ports.health[index].port(),
            mqtt = ports.mqtt[index].port(),
            kafka = ports.kafka[index].port(),
            sqs = ports.brokers[index],
            origin = self.origin,
        )
    }
    pub(crate) async fn prepare_host(&self, fresh: bool) -> Server {
        let i = usize::from(!fresh);
        let server = Server {
            id: (i + 1) as u64,
            incarnation: Uuid::new_v4(),
            endpoint: self.ports.ps[i].to_string(),
        };
        let pm = &self.managers;
        execute(pm, Change::Register(server.clone())).await;
        for (table, id, binding) in [(TABLE, RANGE, "range"), (TableId(1), MQTT_RANGE, "mqtt")] {
            if fresh {
                let range = RangePartition {
                    id,
                    table,
                    lower: None,
                    upper: None,
                };
                let spec = PartitionSpec {
                    range,
                    generation: Uuid::new_v4(),
                    binding: self.objects(binding),
                    managed_failover: false,
                };
                let bootstrap = Change::Bootstrap {
                    table,
                    partitions: vec![spec],
                };
                execute(pm, bootstrap).await;

                let assign = Change::Assign {
                    partition: id,
                    expected_epoch: 0,
                    server_id: server.id,
                    incarnation: server.incarnation,
                };
                execute(pm, assign).await;
                if self.single && id == RANGE {
                    // The RF2 owner could legitimately claim MQTT. Assign it only
                    // after the weak process has been reaped.
                    self.reject_weak_owner(&Self::host_config(&server)).await;
                }
            } else {
                let prev = pm.directory().await.unwrap().map.routes[&id.0].epoch;
                let move_range = Change::BeginMove {
                    partition: id,
                    expected_epoch: prev,
                    target: server.id,
                    incarnation: server.incarnation,
                };
                execute(pm, move_range).await;
                let operation = pm.directory().await.unwrap().transfers[&id.0].operation;
                let fence = Change::ConfirmIsolation {
                    partition: id,
                    operation,
                    source_epoch: prev,
                    wal_evidence: "Previous owning broker killed and reaped before restart".into(),
                    manifest_evidence:
                        "Exclusive fixture-owned object directory; previous owner reaped".into(),
                };
                execute(pm, fence).await;
            }
        }
        server
    }
}
