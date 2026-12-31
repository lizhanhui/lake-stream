use std::sync::Arc;
use std::time::Duration;

use common::config::{
    FailoverConfig, MetadataBackendKind, PartitionManagerConfig, RaftConfig, RaftPeerConfig,
};
use partition_manager::PartitionManager;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

use crate::helpers::Cluster;

// Exercise PM-owned layout reconciliation without needing an external PM binary,
// a journal-capable kernel, or a Python environment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_directory_does_not_publish_an_unopened_sqs_range() {
    let mut cluster = Cluster::new("https://127.0.0.1:9324".into());
    let dir = TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    cluster.managers.endpoints = vec![addr.clone()];
    let config = PartitionManagerConfig {
        listen: addr,
        cluster: cluster.managers.cluster.clone(),
        metadata_backend: MetadataBackendKind::Raft,
        raft_bootstrap: true,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_data_dir: dir.path().display().to_string(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: "127.0.0.1:0".into(),
                rpc_addr: String::new(),
            }],
            ..Default::default()
        },
        failover: FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            ..Default::default()
        },
        tables: cluster.pm_tables(),
        ..Default::default()
    };
    let pm = Arc::new(PartitionManager::start(config).await.unwrap());
    let task = tokio::spawn(partition_manager::serve(listener, pm.clone()));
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
    task.abort();
    pm.stop().await.unwrap();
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
