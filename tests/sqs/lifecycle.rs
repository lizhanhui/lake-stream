use std::time::Duration;

use common::config::FailoverConfig;
use tokio::time::{sleep, timeout};

use crate::helpers::Cluster;
use crate::support;

// Exercise PM-owned layout reconciliation without needing a journal-capable kernel
// or a Python environment, using the built `partition-manager` binary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_directory_does_not_publish_an_unopened_sqs_range() {
    let mut cluster = Cluster::new("https://127.0.0.1:9324".into());
    let pm = support::DisposablePm::start_managed(
        &cluster.managers.cluster,
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            ..Default::default()
        },
        cluster.pm_tables(),
    )
    .await;
    cluster.managers.endpoints = vec![pm.addr.clone()];
    cluster.managers.lifecycle_endpoints = vec![pm.lifecycle_addr.clone()];
    let directory = timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(dir) = cluster.managers.directory().await
                && dir.map.tables.contains_key(&20)
                && dir.map.tables.contains_key(&1)
            {
                return dir;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("single-voter PM election and managed table bootstrap");
    assert_eq!(directory.map.tables[&20].len(), 1);
    assert_eq!(directory.map.tables[&1].len(), 1);
    assert!(directory.map.routes.is_empty());
    assert!(directory.pending.is_empty());
    pm.stop().await;
}

pub(super) async fn exercise(cluster: &Cluster) {
    cluster.python(r#"
attrs = {'VisibilityTimeout':'45'}
def create(client):
    return client.create_queue(QueueName=name, Attributes=attrs)['QueueUrl']
with ThreadPoolExecutor(2) as pool:
    urls = list(pool.map(create, [a, b]))
assert urls == [url, url], urls
time.sleep(1)
assert b.get_queue_url(QueueName=name)['QueueUrl'] == url
assert a.list_queues(QueueNamePrefix=name)['QueueUrls'] == [url]
assert b.get_queue_attributes(QueueUrl=url, AttributeNames=['VisibilityTimeout'])['Attributes'] == attrs
expect(('QueueNameExists','QueueAlreadyExists'), b.create_queue,
       QueueName=name, Attributes={'VisibilityTimeout':'60'})
a.send_message(QueueUrl=url, MessageBody='previous incarnation')
a.delete_queue(QueueUrl=url)
expect(('QueueDeletedRecently',), create, b)
assert not b.list_queues(QueueNamePrefix=name).get('QueueUrls')
"#, "lifecycle").await;
}
