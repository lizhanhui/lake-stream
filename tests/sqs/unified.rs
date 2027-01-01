use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use broker_core::cluster::BROKER_STATE_DEAD;
use broker_core::config::BrokerConfig;
use client::ClusterClient;
use common::errors::StorageError;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, FetchRequest, FetchResponse, MetadataRequest, MetadataResponse, ProduceRequest,
    ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use partition_client::control::{Change, PmReply, Rejection};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS};
use sqlx::MySqlPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::time::{sleep, timeout};

use self::kafka_wire::{RawKafkaClient, encode_kafka_batch};
use super::{BROKER, Cluster, Member, POLL, RANGE, STARTUP, TABLE, try_execute};

#[path = "../support/kafka_wire.rs"]
mod kafka_wire;

impl Cluster {
    pub(super) async fn reject_weak_owner(&self) {
        // An RF2 broker without SQS must never receive or provision the RF3 SQS range
        // via either automatic PM placement or an explicit operator Assign.
        let mut config: toml::Table = toml::from_str(&self.broker_config(1, false)).unwrap();
        config.remove("sqs");
        config["mqtt_port"] = 0.into();
        config["partition"]["replication_factor"] = 2.into();
        let weak = toml::to_string(&config).unwrap();
        let mut child = self
            .command(Path::new(BROKER), "weak-owner", &["--config"], weak)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let weak_server = timeout(STARTUP, async {
            loop {
                if let Ok(dir) = self.managers.directory().await
                    && let Some(server) = dir.map.servers.values().next().cloned()
                {
                    return server;
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("weak owner did not enroll with PM");
        // Wait across multiple PM reconcile ticks: PM must refuse automatic placement onto RF2.
        sleep(Duration::from_millis(500)).await;
        let before = self.managers.directory().await.unwrap();
        assert!(before.map.routes.is_empty());
        assert!(before.pending.is_empty());

        // PM's committed WAL profile check also rejects an explicit Assign to the RF2 PS.
        let reply = try_execute(
            &self.managers,
            Change::Assign {
                partition: RANGE,
                expected_epoch: 0,
                server_id: weak_server.id,
                incarnation: weak_server.incarnation,
            },
        )
        .await;
        assert!(
            matches!(reply, PmReply::Outcome(Err(Rejection::InvalidServer))),
            "expected PM profile rejection for weak owner, got {reply:?}"
        );
        child.kill().await.unwrap();
        let _ = child.wait().await;

        let directory = self.managers.directory().await.unwrap();
        assert!(directory.map.routes.is_empty());
        assert!(directory.pending.is_empty());
        assert_eq!(directory.map.revision, before.map.revision);
        assert!(
            fs::read_dir(self.root.path().join("range"))
                .unwrap()
                .next()
                .is_none()
        );
        let spec = &directory.map.tables[&TABLE.0][0];
        let wal = format!("partition-{}-{}", RANGE.0, spec.generation);
        let client = ClusterClient::new(self.ports.sm.map(|a| a.to_string()).to_vec());
        let result = client.describe_stream_by_name(&wal).await;
        assert!(
            matches!(result, Err(StorageError::UnknownStream { .. })),
            "expected no SQS WAL, got {result:?}"
        );
    }

    pub(super) async fn reject_bad_peer(&self) {
        // MQTT TLS loads after SQS starts. A failed startup must unwind both
        // admission and SQL membership before the real peer reuses its ports.
        let config = format!(
            "mqtt_tls_cert_path = 'missing.pem'\nmqtt_tls_key_path = 'key.pem'\n{}",
            self.broker_config(1, false)
        );
        let mut child = self.spawn(Path::new(BROKER), "bad-peer", &["--config"], config);
        assert!(
            !timeout(Duration::from_secs(10), child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        let config: BrokerConfig = toml::from_str(&self.broker_config(1, false)).unwrap();
        let pool = MySqlPool::connect(&config.mysql_url()).await.unwrap();
        let state: u8 = sqlx::query_scalar("SELECT state FROM broker_node WHERE broker_id = 2")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(state, BROKER_STATE_DEAD);
        pool.close().await;
    }

    pub(super) async fn check_broker_ready(&self) {
        assert!(self.admin("/readyz").await.starts_with("HTTP/1.1 200"));
        let mut kafka = RawKafkaClient::connect(self.ports.kafka[0]).await;
        let md: MetadataResponse = kafka
            .call(ApiKey::Metadata, 12, &MetadataRequest::default())
            .await;
        assert!(!md.brokers.is_empty());
        TcpStream::connect(self.ports.mqtt[0]).await.unwrap();
    }

    pub(crate) async fn check_isolation(&self, phase: &str) {
        timeout(STARTUP, self.exchange(phase))
            .await
            .expect("mixed protocol timeout");
    }

    async fn exchange(&self, phase: &str) {
        let name = format!("{}-{phase}", self.managers.cluster);
        let topic = TopicName(StrBytes::from_string(name.clone()));
        let opts = MqttOptions::new("observer", "127.0.0.1", self.ports.mqtt[0].port());
        let (mqtt, mut events) = AsyncClient::new(opts, 16);
        mqtt.subscribe("#", QoS::AtLeastOnce).await.unwrap();
        while !matches!(
            events.poll().await.unwrap(),
            Event::Incoming(Incoming::SubAck(_))
        ) {}
        self.python(
            r#"
assert a.create_queue(QueueName=name)['QueueUrl'] == url
a.create_queue(QueueName=name+'-private')
a.send_message(QueueUrl=url,MessageBody='sqs')
"#,
            phase,
        )
        .await;
        let mut kafka = RawKafkaClient::connect(self.ports.kafka[0]).await;
        let batch = encode_kafka_batch(&[(1_700_000_000_001, "k", "kafka")], Compression::None);
        let req = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(topic.clone())
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]);
        let response: ProduceResponse = kafka.call(ApiKey::Produce, 9, &req).await;
        assert_eq!(response.responses[0].partition_responses[0].error_code, 0);
        mqtt.publish(&name, QoS::AtLeastOnce, false, b"mqtt".as_slice())
            .await
            .unwrap();
        let mut seen = Vec::new();
        let mut ack = false;
        while seen.len() < 2 || !ack {
            match events.poll().await.unwrap() {
                Event::Incoming(Incoming::Publish(p)) => {
                    assert_eq!(p.topic, name);
                    seen.push(p.payload.to_vec());
                }
                Event::Incoming(Incoming::PubAck(_)) => ack = true,
                _ => (),
            }
        }
        assert_eq!(seen, [b"kafka".to_vec(), b"mqtt".to_vec()]);
        let metadata: MetadataResponse = kafka
            .call(
                ApiKey::Metadata,
                12,
                &MetadataRequest::default().with_topics(None),
            )
            .await;
        assert!(
            metadata
                .topics
                .iter()
                .any(|t| t.name.as_ref() == Some(&topic))
        );
        let private = format!("{name}-private");
        assert!(
            !metadata
                .topics
                .iter()
                .filter_map(|t| t.name.as_ref())
                .any(|t| t.0.as_str() == private || t.0.as_str().starts_with("sqs/v1/"))
        );
        let req = FetchRequest::default()
            .with_max_wait_ms(1000)
            .with_min_bytes(1)
            .with_max_bytes(1 << 20)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(topic)
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1 << 20),
                    ]),
            ]);
        let response: FetchResponse = kafka.call(ApiKey::Fetch, 11, &req).await;
        let part = &response.responses[0].partitions[0];
        assert_eq!(part.error_code, 0);
        assert_eq!(part.high_watermark, 2);
        let mut raw = part.records.clone().unwrap();
        let mut fetched = Vec::new();
        while !raw.is_empty() {
            for record in RecordBatchDecoder::decode(&mut raw).unwrap().records {
                fetched.push(record.value.unwrap().to_vec());
            }
        }
        assert_eq!(fetched, seen);
        self.python(
            r#"
msg, = a.receive_message(QueueUrl=url,MaxNumberOfMessages=10,WaitTimeSeconds=2)['Messages']
assert msg['Body']=='sqs'
a.delete_message(QueueUrl=url,ReceiptHandle=msg['ReceiptHandle'])
assert not b.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')
"#,
            phase,
        )
        .await;
        assert!(
            timeout(Duration::from_millis(300), async {
                while !matches!(
                    events.poll().await.unwrap(),
                    Event::Incoming(Incoming::Publish(_))
                ) {}
            })
            .await
            .is_err()
        );
    }

    async fn admin(&self, path: &str) -> String {
        let mut stream = TcpStream::connect(self.ports.health[0]).await.unwrap();
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        reply
    }

    pub(crate) async fn graceful_shutdown(&mut self) {
        for path in ["/healthz", "/readyz", "/readyz/sqs"] {
            assert!(self.admin(path).await.starts_with("HTTP/1.1 200"));
        }
        let mut sdk=self.sdk().args(["-c",r#"
import boto3,os
s=boto3.client('sqs',region_name='us-east-1',endpoint_url=os.environ['LAKE_SQS_ENDPOINT'],aws_access_key_id=os.environ['LAKE_SQS_ACCESS_KEY_ID'],aws_secret_access_key=os.environ['LAKE_SQS_SECRET_ACCESS_KEY'])
s.receive_message(QueueUrl=os.environ['PARK_URL'],WaitTimeSeconds=20)
"#]).env("PARK_URL",format!("{}/123456789012/{}-after",self.origin,self.managers.cluster)).spawn().unwrap();
        timeout(Duration::from_secs(10), async {
            while !self
                .admin("/metrics")
                .await
                .contains("sqs_parked_receives 1\n")
            {
                sleep(POLL).await;
            }
        })
        .await
        .expect("receive did not park");
        let mut broker = self.processes.remove(&Member::Broker(0)).unwrap();
        let pid = broker.id().unwrap();
        assert!(
            Command::new("kill")
                .arg("-TERM")
                .arg(pid.to_string())
                .status()
                .await
                .unwrap()
                .success()
        );
        assert!(
            timeout(Duration::from_secs(15), broker.wait())
                .await
                .expect("shutdown waited on parked receive")
                .unwrap()
                .success()
        );
        sdk.kill().await.unwrap();
        self.stop().await;
    }
}
