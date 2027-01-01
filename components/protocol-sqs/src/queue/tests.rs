mod dlq;
mod fifo;

use std::future;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

use async_trait::async_trait;
use broker_kv::{
    Cursor, Key, Mutation, Page, PageLimit, Partition, PartitionId, Query, RangePartition, Record,
    Result as KvResult,
};
use object_store::memory::InMemory;
use partition_server::PartitionStore;
use serde_json::{Value, json};
use slatedb_wal::slatedb::{Db, config::Settings};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::payload::Pointer;
use super::*;

#[derive(Default)]
struct Log {
    data: Mutex<Vec<Value>>,
    hold_offset: Option<u64>,
    appended: Notify,
    release: Notify,
    fail_reads: AtomicBool,
}

#[async_trait]
impl PayloadLog for Log {
    async fn provision(&self, _: &str, _: Uuid, _: Uuid, bound: Option<u64>) -> Result<u64> {
        Ok(bound.unwrap_or(1))
    }
    async fn append(&self, stream: u64, _: Uuid, _: u64, _: Uuid, data: &Value) -> Result<Pointer> {
        let offset = {
            let mut log = self.data.lock().unwrap();
            log.push(data.clone());
            log.len() as u64
        };
        if self.hold_offset == Some(offset) {
            self.appended.notify_one();
            self.release.notified().await;
        }
        Ok(Pointer::new(stream, offset, 1, b"test"))
    }
    async fn read(&self, _: u64, _: Uuid, _: u64, _: Uuid, p: &Pointer) -> Result<Value> {
        if self.fail_reads.load(Ordering::Acquire) {
            return Err(Error::ServiceUnavailable);
        }
        self.data
            .lock()
            .unwrap()
            .get(p.offset as usize - 1)
            .cloned()
            .ok_or(Error::ServiceUnavailable)
    }
    async fn verify(&self, _: &str, _: u64) -> Result<()> {
        Ok(())
    }
    async fn reclaim(&self, _: &str, _: u64) -> Result<()> {
        Ok(())
    }
}

async fn open() -> (Store, Arc<AtomicU64>, Arc<PartitionStore>) {
    let settings = Settings {
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: Some(Duration::from_millis(1)),
        ..Default::default()
    };
    let db = Db::builder("sqs", Arc::new(InMemory::new()))
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    let range = RangePartition {
        id: PartitionId(1),
        table: TableId(20),
        lower: None,
        upper: None,
    };
    let ps = Arc::new(PartitionStore::from_db(db, range).await.unwrap());
    let now = Arc::new(AtomicU64::new(2_000_000_000));
    let time = now.clone();
    let store = Store::new(
        PartitionClient::direct(ps.clone()),
        Arc::new(Log::default()),
        TableId(20),
        "test",
        "us-east-1",
        Arc::new(move || Ok(time.load(Ordering::SeqCst))),
        Tokens::test(),
    );
    (store, now, ps)
}
const ACCOUNT: &str = "123456789012";

// Stop a frontend after the selected durable write but before it observes the reply.
struct Interrupt {
    ps: Arc<PartitionStore>,
    remaining: AtomicU64,
    committed: Notify,
}

#[async_trait]
impl Partition for Interrupt {
    async fn get(&self, key: &Key) -> KvResult<Option<Record>> {
        self.ps.get(key).await
    }
    async fn multi_get(&self, keys: &[Key]) -> KvResult<Vec<Option<Record>>> {
        self.ps.multi_get(keys).await
    }
    async fn scan(&self, query: Query, limit: PageLimit, cursor: Option<Cursor>) -> KvResult<Page> {
        self.ps.scan(query, limit, cursor).await
    }
    async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> KvResult<u64> {
        let rev = self.ps.write_batch(id, ops).await?;
        if self.remaining.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.committed.notify_one();
            future::pending::<()>().await;
        }
        Ok(rev)
    }
}

#[tokio::test]
async fn sweep_finishes_each_interrupted_create_and_delete_step() {
    for step in 1..=10 {
        let (mut s, _, ps) = open().await;
        let fault = Arc::new(Interrupt {
            ps: ps.clone(),
            remaining: AtomicU64::new(step),
            committed: Notify::new(),
        });
        s.kv = PartitionClient::direct(fault.clone());
        tokio::select! {
            _ = fault.committed.notified() => (),
            _ = async {
                let q = s.create(ACCOUNT, "interrupted", Spec::default()).await.unwrap();
                s.delete_queue(&q).await.unwrap();
            } => panic!("did not interrupt commit {step}"),
        }
        s.kv = PartitionClient::direct(ps.clone());
        for _ in 0..4 {
            s.sweep().await.unwrap();
        }
        let resolved = s.resolve(ACCOUNT, "interrupted").await;
        if step <= 4 {
            let q = resolved.unwrap();
            assert_eq!(
                s.create(ACCOUNT, "interrupted", Spec::default())
                    .await
                    .unwrap()
                    .id,
                q.id
            );
        } else {
            assert!(matches!(resolved, Err(Error::QueueDoesNotExist)));
            assert!(matches!(
                s.create(ACCOUNT, "interrupted", Spec::default()).await,
                Err(Error::QueueDeletedRecently)
            ));
        }
        assert!(
            s.rows(&s.directory(ACCOUNT), b"O/", None, 1)
                .await
                .unwrap()
                .is_empty()
        );
        ps.close().await.unwrap();
    }
}

#[tokio::test]
async fn stalled_payload_cannot_publish_across_purge_or_delete() {
    for delete in [false, true] {
        let (mut s, now, ps) = open().await;
        let log = Arc::new(Log {
            hold_offset: Some(1),
            ..Log::default()
        });
        s.log = log.clone();
        let q = s.create(ACCOUNT, "stalled", Spec::default()).await.unwrap();
        let body = json!({"MessageBody":"not published"});
        let fence = async {
            log.appended.notified().await;
            if delete {
                s.delete_queue(&q).await.unwrap();
                now.fetch_add(61_000, Ordering::SeqCst);
                let fresh = s.create(ACCOUNT, "stalled", Spec::default()).await.unwrap();
                assert_ne!(q.id, fresh.id);
            } else {
                s.purge(&q).await.unwrap();
            }
            log.release.notify_one();
        };
        let (send, ()) = tokio::join!(s.send(&q, &body, "u"), fence);
        assert_eq!(send, Err(Error::ServiceUnavailable));
        let current = s.resolve(ACCOUNT, "stalled").await.unwrap();
        assert!(
            s.claim(&current, &json!({}), 1, None)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(s.stats.appends.load(Ordering::Relaxed), 1);
        assert_eq!(s.stats.published.load(Ordering::Relaxed), 0);
        ps.close().await.unwrap();
    }
}

#[tokio::test]
async fn live_bytes_and_in_flight_slots_follow_generation_and_delivery() {
    let (mut s, _, ps) = open().await;
    s.max_in_flight = 1;
    s.max_live_bytes = 6;
    let q = s.create(ACCOUNT, "limits", Spec::default()).await.unwrap();
    let input = json!({"MessageBody":"abc"});
    s.send(&q, &input, "u").await.unwrap();
    s.send(&q, &input, "u").await.unwrap();
    let first = s.claim(&q, &json!({}), 2, Some(60)).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(
        s.claim(&q, &json!({}), 1, Some(60)).await,
        Err(Error::OverLimit)
    );
    assert_eq!(s.send(&q, &input, "u").await, Err(Error::OverLimit));
    s.ack(&q, first[0]["ReceiptHandle"].as_str().unwrap(), None)
        .await
        .unwrap();
    s.send(&q, &input, "u").await.unwrap();
    s.purge(&q).await.unwrap();
    let q = s.resolve(ACCOUNT, "limits").await.unwrap();
    s.send(&q, &json!({"MessageBody":"abcdef"}), "u")
        .await
        .unwrap();
    ps.close().await.unwrap();
}

#[tokio::test]
async fn directory_fences_name_reuse_and_separates_accounts() {
    let (s, now, ps) = open().await;
    let (a, b) = tokio::join!(
        s.create(ACCOUNT, "orders", Spec::default()),
        s.create(ACCOUNT, "orders", Spec::default())
    );
    let q = a.unwrap();
    assert_eq!(q.id, b.unwrap().id);
    assert!(matches!(
        s.resolve("123456789013", "orders").await,
        Err(Error::QueueDoesNotExist)
    ));
    s.delete_queue(&q).await.unwrap();
    assert!(matches!(
        s.create(ACCOUNT, "orders", Spec::default()).await,
        Err(Error::QueueDeletedRecently)
    ));
    now.fetch_add(61_000, Ordering::SeqCst);
    let next = s.create(ACCOUNT, "orders", Spec::default()).await.unwrap();
    assert_ne!(q.id, next.id);
    assert!(s.guard(&q).await.is_err());
    ps.close().await.unwrap();
}

#[tokio::test]
async fn only_one_lease_and_stale_delete_cannot_delete_redelivery() {
    let (s, now, ps) = open().await;
    let q = s.create(ACCOUNT, "work", Spec::default()).await.unwrap();
    let req = json!({"MessageBody":"hello", "DelaySeconds":1});
    let sent = s.send(&q, &req, "user").await.unwrap();
    let recv = json!({"AttributeNames":["All"]});
    assert!(s.claim(&q, &recv, 1, Some(10)).await.unwrap().is_empty());
    now.fetch_add(2000, Ordering::SeqCst);
    let (a, b) = tokio::join!(
        s.claim(&q, &recv, 1, Some(10)),
        s.claim(&q, &recv, 1, Some(10))
    );
    let result: Vec<_> = a.unwrap().into_iter().chain(b.unwrap()).collect();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["MessageId"], sent["MessageId"]);
    let old = result[0]["ReceiptHandle"].as_str().unwrap();
    s.ack(&q, old, Some(20)).await.unwrap();
    now.fetch_add(11_000, Ordering::SeqCst);
    assert!(s.claim(&q, &recv, 1, Some(10)).await.unwrap().is_empty());
    now.fetch_add(10_000, Ordering::SeqCst);
    let new = s.claim(&q, &recv, 1, Some(10)).await.unwrap();
    assert_eq!(new[0]["Attributes"]["ApproximateReceiveCount"], "2");
    s.ack(&q, old, None).await.unwrap();
    let handle = new[0]["ReceiptHandle"].as_str().unwrap();
    assert_ne!(old, handle);
    s.ack(&q, handle, Some(0)).await.unwrap();
    assert_eq!(s.claim(&q, &recv, 10, Some(0)).await.unwrap().len(), 1);
    s.purge(&q).await.unwrap();
    assert_eq!(s.purge(&q).await.unwrap_err(), Error::PurgeQueueInProgress);
    assert!(s.claim(&q, &recv, 10, Some(10)).await.unwrap().is_empty());
    ps.close().await.unwrap();
}
#[tokio::test]
async fn acknowledge_one_while_another_message_is_ready() {
    let (s, _, ps) = open().await;
    let q = s.create(ACCOUNT, "work", Spec::default()).await.unwrap();
    for body in ["first", "second"] {
        s.send(&q, &json!({"MessageBody":body}), "user")
            .await
            .unwrap();
    }
    let first = s.claim(&q, &json!({}), 1, Some(30)).await.unwrap();
    s.ack(&q, first[0]["ReceiptHandle"].as_str().unwrap(), None)
        .await
        .unwrap();
    let next = s.claim(&q, &json!({}), 1, Some(30)).await.unwrap();
    assert_eq!(next[0]["Body"], "second");
    ps.close().await.unwrap();
}

#[tokio::test]
async fn fair_tenants_and_retention_floor_survive_config_changes() {
    let (s, now, ps) = open().await;
    let q = s.create(ACCOUNT, "fair", Spec::default()).await.unwrap();
    for group in ["busy", "busy", "busy", "quiet"] {
        s.send(
            &q,
            &json!({"MessageBody":group,"MessageGroupId":group}),
            "u",
        )
        .await
        .unwrap();
    }
    let messages = s.claim(&q, &json!({}), 2, Some(300)).await.unwrap();
    assert_eq!(messages[0]["Body"], "busy");
    assert_eq!(messages[1]["Body"], "quiet");
    now.fetch_add(61_000, Ordering::SeqCst);
    for seconds in ["60", "1000"] {
        s.update(
            &q,
            "SetQueueAttributes",
            &json!({"Attributes":{"MessageRetentionPeriod":seconds}}),
        )
        .await
        .unwrap();
    }
    s.sweep().await.unwrap();
    assert!(
        s.claim(&q, &json!({}), 10, Some(30))
            .await
            .unwrap()
            .is_empty()
    );
    let counts = s
        .attributes(&q, &json!({"AttributeNames":["All"]}), "queue")
        .await
        .unwrap();
    assert_eq!(
        counts["Attributes"]["ApproximateNumberOfMessagesNotVisible"],
        "0"
    );
    ps.close().await.unwrap();
}

#[tokio::test]
async fn list_is_literal_scoped_authenticated_and_authorized_before_pagination() {
    let (s, now, ps) = open().await;
    for name in ["a_x", "a_y", "a_z", "ay"] {
        s.create(ACCOUNT, name, Spec::default()).await.unwrap();
    }
    let (page, next) = s
        .list(ACCOUNT, "one", "a_", Some(1), None, |n| n != "a_x")
        .await
        .unwrap();
    assert_eq!(page, ["a_y"]);
    let token = next.as_deref();
    assert!(token.is_some());
    let second = s
        .list(ACCOUNT, "one", "a_", Some(1), token, |_| true)
        .await
        .unwrap();
    assert_eq!(second, (vec!["a_z".to_owned()], None));
    for (principal, prefix) in [("two", "a_"), ("one", "a")] {
        assert_eq!(
            s.list(ACCOUNT, principal, prefix, Some(1), token, |_| true)
                .await,
            Err(Error::InvalidNextToken)
        );
    }
    now.fetch_add(900_000, Ordering::SeqCst);
    assert_eq!(
        s.list(ACCOUNT, "one", "a_", Some(1), token, |_| true).await,
        Err(Error::InvalidNextToken)
    );
    ps.close().await.unwrap();
}
#[tokio::test]
#[ignore = "requires the pinned Boto3 SDK (JSON or legacy Query)"]
async fn sdk_standard_against_http_adapter() {
    run_sdk("interop.py", "standard").await;
}

#[tokio::test]
#[ignore = "requires Boto3 JSON or legacy Query"]
async fn sdk_dlq_against_http_adapter() {
    run_sdk("interop.py", "dlq").await;
}

#[tokio::test]
#[ignore = "requires Boto3 JSON or legacy Query"]
async fn sdk_fifo_against_http_adapter() {
    run_sdk("interop.py", "fifo").await;
}

#[tokio::test]
#[ignore = "requires Boto3 and a second account"]
async fn sdk_account_isolation_and_disconnect() {
    run_sdk("interop.py", "isolation").await;
}

#[tokio::test]
#[ignore = "creates and deletes 1001 queues via Boto3"]
async fn sdk_pagination() {
    run_sdk("interop.py", "pagination").await;
}

#[tokio::test]
#[ignore = "requires Boto3, NODE_PATH and LAKE_SQS_JAVA_CP"]
async fn sdk_java_and_javascript() {
    run_sdk("clients.py", "java").await;
    run_sdk("clients.py", "js").await;
}

async fn run_sdk(script: &str, gate: &str) {
    use tokio::net::TcpListener;
    use tokio::process::Command;
    use tokio::sync::Semaphore;
    use tokio_util::sync::CancellationToken;

    use crate::{AllowAllProvider, SqsConfig, SqsContext, SqsServer, auth::Auth, server::Metrics};

    let (store, _, ps) = open().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = format!("http://{addr}");
    let access = Uuid::new_v4().simple().to_string();
    let secret = Uuid::new_v4().simple().to_string();
    let other_access = Uuid::new_v4().simple().to_string();
    let other_secret = Uuid::new_v4().simple().to_string();
    let fixture = json!({
        "listen":addr,"origin":origin,"region":"us-east-1","development_http":true,"enable_query":true,"enable_fifo":matches!(gate,"fifo"|"dlq"),"enable_dlq":gate=="dlq",
        "acknowledge_no_sse":true,"receipt_key_env":"RECEIPT","pagination_key_env":"PAGE",
        "identities":[{"account":ACCOUNT,"principal":"sdk","access_key_env":"KEY","secret_key_env":"SECRET","queue_prefix":"lake-",
            "actions":["ListDeadLetterSourceQueues","CreateQueue","GetQueueUrl","DeleteQueue","ListQueues","TagQueue","UntagQueue","ListQueueTags","GetQueueAttributes","SetQueueAttributes","PurgeQueue","SendMessage","ReceiveMessage","ChangeMessageVisibility","DeleteMessage"]},
            {"account":"123456789013","principal":"other","access_key_env":"OTHER_KEY",
             "secret_key_env":"OTHER_SECRET","queue_prefix":"lake-","actions":["ListQueues","ReceiveMessage"]}]
    });
    let config: SqsConfig = serde_json::from_value(fixture).unwrap();
    crate::validate(&config, "test").unwrap();
    let auth = Auth::load(&config, |name| match name {
        "KEY" => Some(access.clone()),
        "SECRET" => Some(secret.clone()),
        "OTHER_KEY" => Some(other_access.clone()),
        "OTHER_SECRET" => Some(other_secret.clone()),
        _ => None,
    })
    .unwrap();
    let context = SqsContext {
        config,
        auth,
        provider: Arc::new(AllowAllProvider),
        store,
        peer_rpc: None,
        metrics: Metrics::default(),
        health: watch::channel(false).0,
        active: Semaphore::new(128),
        parked: Semaphore::new(1024),
        outbound: Arc::new(Semaphore::new(112 * 1024 * 1024)),
        shutdown: CancellationToken::new(),
    };
    context.probe(true).await.unwrap();
    context.set_ready(true);
    let server = SqsServer::start_endpoint(listener, Arc::new(context), None)
        .await
        .unwrap();
    let status = Command::new("python3")
        .args([
            "-B",
            &format!("../../tests/sqs/sdk/{script}"),
            gate,
            "--no-retry",
        ])
        .env("LAKE_SQS_ENDPOINT", &origin)
        .env("LAKE_SQS_ENDPOINT_B", &origin)
        .env("LAKE_SQS_ORIGIN", &origin)
        .env("LAKE_SQS_ACCESS_KEY_ID", access)
        .env("LAKE_SQS_SECRET_ACCESS_KEY", secret)
        .env("LAKE_SQS_OTHER_ACCESS_KEY_ID", other_access)
        .env("LAKE_SQS_OTHER_SECRET_ACCESS_KEY", other_secret)
        .env("LAKE_SQS_REGION", "us-east-1")
        .env_remove("LAKE_SQS_SESSION_TOKEN")
        .env_remove("LAKE_SQS_OTHER_SESSION_TOKEN")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .kill_on_drop(true)
        .status()
        .await
        .unwrap();
    server.stop().await;
    ps.close().await.unwrap();
    assert!(status.success());
}
#[tokio::test]
async fn zero_visibility_rotates_ready_tenants() {
    let (s, _, ps) = open().await;
    let q = s.create(ACCOUNT, "fair", Spec::default()).await.unwrap();
    for group in ["first", "quiet"] {
        s.send(
            &q,
            &json!({"MessageBody":group,"MessageGroupId":group}),
            "u",
        )
        .await
        .unwrap();
    }
    for expected in ["first", "quiet", "first"] {
        let out = s.claim(&q, &json!({}), 1, Some(0)).await.unwrap();
        assert_eq!(out[0]["Body"], expected);
    }
    ps.close().await.unwrap();
}

#[tokio::test]
async fn poll_from_retired_generation_cannot_claim_post_purge_message() {
    let (s, _, ps) = open().await;
    let q = s.create(ACCOUNT, "cut", Spec::default()).await.unwrap();
    let admitted = s.resolve(ACCOUNT, "cut").await.unwrap();
    s.purge(&q).await.unwrap();
    let fresh = s.resolve(ACCOUNT, "cut").await.unwrap();
    s.send(&fresh, &json!({"MessageBody":"survivor"}), "u")
        .await
        .unwrap();
    assert!(
        s.claim(&admitted, &json!({}), 1, Some(30))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s.claim(&fresh, &json!({}), 1, Some(30)).await.unwrap()[0]["Body"],
        "survivor"
    );
    ps.close().await.unwrap();
}
#[tokio::test]
async fn wakeups_and_failed_clock_samples_are_isolated() {
    let (mut s, _, ps) = open().await;
    let first = s.create(ACCOUNT, "one", Spec::default()).await.unwrap();
    let other = s.create(ACCOUNT, "two", Spec::default()).await.unwrap();
    let one = s.subscribe(&first);
    let concurrent = s.subscribe(&first);
    let t = Instant::now();
    assert!(one.start_probe(t));
    assert!(!concurrent.start_probe(t));
    assert!(concurrent.start_probe(t + Duration::from_millis(250)));
    let two = s.subscribe(&other);
    s.send(&first, &json!({"MessageBody":"body"}), "u")
        .await
        .unwrap();
    assert!(one.changes.has_changed().unwrap());
    assert!(!two.changes.has_changed().unwrap());
    assert!(one.start_probe(Instant::now()));
    assert!(two.start_probe(Instant::now()));
    let clock = s.clock.clone();
    s.clock = Arc::new(|| Err(Error::ServiceUnavailable));
    assert_eq!(s.purge(&first).await, Err(Error::ServiceUnavailable));
    assert_eq!(s.drain(&first, 1).await, Err(Error::ServiceUnavailable));
    s.clock = clock;
    assert_eq!(s.claim(&first, &json!({}), 1, None).await.unwrap().len(), 1);
    ps.close().await.unwrap();
}

#[tokio::test]
async fn a_large_account_does_not_delay_other_scopes_or_lose_its_place() {
    let (s, now, ps) = open().await;
    let mut queues = Vec::new();
    for i in 0..18 {
        let account = if i == 17 { "987654321012" } else { ACCOUNT };
        let q = s
            .create(account, &format!("jobs-{i:02}"), Spec::default())
            .await
            .unwrap();
        s.send(&q, &json!({"MessageBody":"body","DelaySeconds":1}), "u")
            .await
            .unwrap();
        queues.push(q);
    }
    now.fetch_add(2000, Ordering::SeqCst);
    let attrs = json!({"AttributeNames":["ApproximateNumberOfMessages"]});
    s.sweep().await.unwrap();
    let metrics = s.stats.render();
    assert!(metrics.contains("sqs_timer_transitions_total 17\n"));
    assert!(metrics.contains("sqs_last_timer_lag_milliseconds 500\n"));
    assert!(!metrics.contains(ACCOUNT));
    assert!(!metrics.contains("jobs-"));
    for (idx, n) in [(0, "1"), (16, "0"), (17, "1")] {
        let counts = s.attributes(&queues[idx], &attrs, "queue").await.unwrap();
        assert_eq!(counts["Attributes"]["ApproximateNumberOfMessages"], n);
    }
    s.sweep().await.unwrap();
    let counts = s.attributes(&queues[16], &attrs, "queue").await.unwrap();
    assert_eq!(counts["Attributes"]["ApproximateNumberOfMessages"], "1");
    ps.close().await.unwrap();
}

#[tokio::test]
async fn dlq_payload_read_failure_preserves_delivery_attempts_at_threshold_three() {
    let settings = Settings {
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: Some(Duration::from_millis(1)),
        ..Default::default()
    };
    let db = Db::builder("sqs_dlq_read_fail", Arc::new(InMemory::new()))
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    let range = RangePartition {
        id: PartitionId(1),
        table: TableId(20),
        lower: None,
        upper: None,
    };
    let ps = Arc::new(PartitionStore::from_db(db, range).await.unwrap());
    let now = Arc::new(AtomicU64::new(2_000_000_000));
    let time = now.clone();
    let log = Arc::new(Log::default());
    let s = Store::new(
        PartitionClient::direct(ps.clone()),
        log.clone(),
        TableId(20),
        "test",
        "us-east-1",
        Arc::new(move || Ok(time.load(Ordering::SeqCst))),
        Tokens::test(),
    );

    // Create DLQ target and routed source with maxReceiveCount = 3.
    s.create(ACCOUNT, "dlq-target", Spec::default())
        .await
        .unwrap();
    let mut src_spec = Spec::default();
    let mut attrs = settings::Strings::new();
    attrs.insert(
        "RedrivePolicy".into(),
        format!(
            "{{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:{ACCOUNT}:dlq-target\",\"maxReceiveCount\":3}}"
        ),
    );
    src_spec.apply(&attrs).unwrap();
    s.create(ACCOUNT, "dlq-src", src_spec).await.unwrap();
    let src = s.resolve(ACCOUNT, "dlq-src").await.unwrap();
    let dlq = s.resolve(ACCOUNT, "dlq-target").await.unwrap();

    s.send(&src, &json!({"MessageBody": "precious"}), "u")
        .await
        .unwrap();

    // Inject 4 consecutive payload read failures (exceeding maxReceiveCount=3).
    // Pre-commit payload read must ensure zero receive attempts are consumed.
    log.fail_reads.store(true, Ordering::Release);
    let recv_input = json!({
        "AttributeNames": ["ApproximateReceiveCount"],
        "MaxNumberOfMessages": 1,
        "VisibilityTimeout": 1
    });
    for _ in 0..4 {
        let err = s
            .poll_claim(&src, &recv_input, 1, Some(1), true)
            .await
            .unwrap_err();
        assert_eq!(err, Error::ServiceUnavailable);
        now.fetch_add(2_000, Ordering::SeqCst);
    }

    // Clear read failure: message must still be on `src` at ApproximateReceiveCount == "1",
    // NOT redriven to `dlq`.
    log.fail_reads.store(false, Ordering::Release);
    let msgs = s
        .poll_claim(&src, &recv_input, 1, Some(30), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["Body"], "precious");
    assert_eq!(msgs[0]["Attributes"]["ApproximateReceiveCount"], "1");

    let dlq_msgs = s
        .poll_claim(&dlq, &recv_input, 1, Some(30), true)
        .await
        .unwrap()
        .unwrap();
    assert!(dlq_msgs.is_empty());
    ps.close().await.unwrap();
}

#[tokio::test]
async fn forwarded_handler_enforces_account_and_outbound_limits_and_identity_guards() {
    use broker_core::config::sqs::{IdentityConfig, SqsConfig};
    use broker_core::sqs_peer::SqsRpcReply;
    use tokio::sync::{Semaphore, watch};
    use tokio_util::sync::CancellationToken;

    use crate::auth::Auth;
    use crate::forward::ForwardedRequest;
    use crate::server::Metrics;
    use crate::{AllowAllProvider, SqsContext};

    let (store, _now, ps) = open().await;
    store
        .create("111111111111", "q1", Spec::default())
        .await
        .unwrap();
    store
        .create("222222222222", "q2", Spec::default())
        .await
        .unwrap();
    let q1 = store.resolve("111111111111", "q1").await.unwrap();
    let q2 = store.resolve("222222222222", "q2").await.unwrap();
    store
        .send(&q1, &json!({"MessageBody": "hello-q1"}), "p1")
        .await
        .unwrap();

    let id_cfg = |acct: &str, ak_env: &str, sk_env: &str| IdentityConfig {
        account: acct.into(),
        principal: format!("p-{acct}"),
        access_key_env: ak_env.into(),
        secret_key_env: sk_env.into(),
        token_env: None,
        not_before_ms: None,
        expires_at_ms: None,
        queue_prefix: String::new(),
        actions: vec![
            "SendMessage".into(),
            "ReceiveMessage".into(),
            "DeleteMessage".into(),
        ],
    };
    let make_ctx = |enable_affinity: bool, s: Store| {
        let cfg = SqsConfig {
            provision: false,
            listen: "127.0.0.1:9324".parse().unwrap(),
            origin: "http://127.0.0.1:9324".into(),
            region: "us-east-1".into(),
            table: 20,
            max_in_flight: 1000,
            max_live_bytes: 1024 * 1024,
            max_active_requests: 16,
            max_outbound_bytes: 16 * 1024 * 1024,
            development_http: true,
            enable_query: false,
            enable_fifo: false,
            enable_dlq: false,
            enable_owner_affinity: enable_affinity,
            tls_cert: None,
            tls_key: None,
            acknowledge_no_sse: true,
            receipt_key_env: "R".into(),
            pagination_key_env: "P".into(),
            previous_receipt_key_envs: Vec::new(),
            previous_pagination_key_envs: Vec::new(),
            identities: vec![
                id_cfg("111111111111", "AK1", "SK1"),
                id_cfg("222222222222", "AK2", "SK2"),
            ],
        };
        let auth = Auth::load(&cfg, |k| match k {
            "AK1" => Some("AKIA1111111111111111".into()),
            "SK1" => Some("secret111111111111111111111111111111".into()),
            "AK2" => Some("AKIA2222222222222222".into()),
            "SK2" => Some("secret222222222222222222222222222222".into()),
            _ => None,
        })
        .unwrap();
        let (health_tx, _) = watch::channel(true);
        SqsContext {
            active: Semaphore::new(cfg.max_active_requests),
            parked: Semaphore::new(64),
            outbound: Arc::new(Semaphore::new(cfg.max_outbound_bytes)),
            config: cfg,
            auth,
            provider: Arc::new(AllowAllProvider),
            store: s,
            peer_rpc: None,
            metrics: Metrics::default(),
            shutdown: CancellationToken::new(),
            health: health_tx,
        }
    };

    let ctx = make_ctx(true, store);
    let far_future = crate::now_ms() + 60_000;

    // 1. Stale queue UUID (queue name reuse) must be rejected BEFORE execution.
    let stale_req = ForwardedRequest {
        account: "111111111111".into(),
        principal: "p-111111111111".into(),
        queue_name: "q1".into(),
        expected_queue_id: Uuid::new_v4(),
        expected_generation: q1.generation,
        action: "SendMessage".into(),
        xml: false,
        input: json!({"MessageBody": "should-not-commit"}),
        expires_at_ms: far_future,
    };
    let reply = ctx
        .handle_forwarded(
            bytes::Bytes::from(serde_json::to_vec(&stale_req).unwrap()),
            far_future,
        )
        .await;
    assert_eq!(reply, SqsRpcReply::RejectedBeforeExecution);

    // 2. Saturate Account 1's active limit -> Account 1 throttled, Account 2 still succeeds!
    let acct1 = ctx.auth.account_limits("111111111111").unwrap();
    let acct1_cap = acct1.active.available_permits() as u32;
    let _held_acct1 = acct1.active.try_acquire_many(acct1_cap).unwrap();

    let send_a1 = ForwardedRequest {
        account: "111111111111".into(),
        principal: "p-111111111111".into(),
        queue_name: "q1".into(),
        expected_queue_id: q1.id(),
        expected_generation: q1.generation,
        action: "SendMessage".into(),
        xml: false,
        input: json!({"MessageBody": "blocked"}),
        expires_at_ms: far_future,
    };
    let r_a1 = ctx
        .handle_forwarded(
            bytes::Bytes::from(serde_json::to_vec(&send_a1).unwrap()),
            far_future,
        )
        .await;
    assert!(
        matches!(r_a1, SqsRpcReply::Completed(b) if std::str::from_utf8(&b).unwrap().contains("RequestThrottled"))
    );

    let send_a2 = ForwardedRequest {
        account: "222222222222".into(),
        principal: "p-222222222222".into(),
        queue_name: "q2".into(),
        expected_queue_id: q2.id(),
        expected_generation: q2.generation,
        action: "SendMessage".into(),
        xml: false,
        input: json!({"MessageBody": "ok-a2"}),
        expires_at_ms: far_future,
    };
    let r_a2 = ctx
        .handle_forwarded(
            bytes::Bytes::from(serde_json::to_vec(&send_a2).unwrap()),
            far_future,
        )
        .await;
    assert!(
        matches!(r_a2, SqsRpcReply::Completed(b) if std::str::from_utf8(&b).unwrap().contains("MessageId"))
    );
    drop(_held_acct1);

    // 3. Exhaust Account 1's outbound byte budget -> ReceiveMessage rejected BEFORE committing lease!
    let out_cap = acct1.outbound.available_permits() as u32;
    let _held_out = acct1.outbound.try_acquire_many(out_cap).unwrap();
    let recv_a1 = ForwardedRequest {
        account: "111111111111".into(),
        principal: "p-111111111111".into(),
        queue_name: "q1".into(),
        expected_queue_id: q1.id(),
        expected_generation: q1.generation,
        action: "ReceiveMessage".into(),
        xml: false,
        input: json!({"AttributeNames": ["ApproximateReceiveCount"], "MaxNumberOfMessages": 1, "VisibilityTimeout": 30}),
        expires_at_ms: far_future,
    };
    let r_out = ctx
        .handle_forwarded(
            bytes::Bytes::from(serde_json::to_vec(&recv_a1).unwrap()),
            far_future,
        )
        .await;
    assert!(
        matches!(r_out, SqsRpcReply::Completed(b) if std::str::from_utf8(&b).unwrap().contains("RequestThrottled"))
    );
    drop(_held_out);

    // After freeing outbound budget, the unleased message is received at ApproximateReceiveCount == "1".
    let r_ok = ctx
        .handle_forwarded(
            bytes::Bytes::from(serde_json::to_vec(&recv_a1).unwrap()),
            far_future,
        )
        .await;
    let SqsRpcReply::Completed(bytes) = r_ok else {
        panic!("expected Completed receive reply");
    };
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        parsed["Ok"]["Messages"][0]["Attributes"]["ApproximateReceiveCount"],
        "1"
    );

    // 4. Disabled affinity switch rejects forwarded requests before execution.
    let (store_off, _, ps_off) = open().await;
    let ctx_off = make_ctx(false, store_off);
    let r_off = ctx_off
        .handle_forwarded(
            bytes::Bytes::from(serde_json::to_vec(&recv_a1).unwrap()),
            far_future,
        )
        .await;
    assert_eq!(r_off, SqsRpcReply::RejectedBeforeExecution);

    ps.close().await.unwrap();
    ps_off.close().await.unwrap();
}
