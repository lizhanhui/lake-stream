use std::time::Duration;

use tokio::time::sleep;

use crate::helpers::Cluster;

pub(super) async fn exercise(cluster: &mut Cluster) {
    let ledger = cluster
        .python(
            r#"
assert a.create_queue(QueueName=name)['QueueUrl'] == url
other = b.create_queue(QueueName=name + '-retention')['QueueUrl']
time.sleep(1)
page = a.list_queues(QueueNamePrefix=name, MaxResults=1)
assert page['QueueUrls'] == [url]
b.send_message(QueueUrl=other, MessageBody='must not resurrect')
ids = [a.send_message(QueueUrl=url, MessageBody=str(i))['MessageId'] for i in range(4)]
first, = b.receive_message(QueueUrl=url, WaitTimeSeconds=5, VisibilityTimeout=1)['Messages']
print(json.dumps([ids, first['ReceiptHandle'], page['NextToken'], other]))
"#,
            "recovery",
        )
        .await;
    cluster.restart_frontend().await;
    cluster
        .python(
            r#"
assert b.get_queue_url(QueueName=name)['QueueUrl'] == url
assert url in a.list_queues(QueueNamePrefix=name)['QueueUrls']
"#,
            "recovery",
        )
        .await;
    cluster.stop().await;
    // Expire PS write receipts while every component (including the ENs) is down.
    sleep(Duration::from_secs(61)).await;
    cluster.reopen().await;
    let script = format!(
        r#"
ids, expired, token, other = json.loads({ledger:?})
page = b.list_queues(QueueNamePrefix=name, MaxResults=1, NextToken=token)
assert page['QueueUrls'] == [other] and not page.get('NextToken')
a.set_queue_attributes(QueueUrl=other, Attributes={{'MessageRetentionPeriod':'60'}})
b.set_queue_attributes(QueueUrl=other, Attributes={{'MessageRetentionPeriod':'3600'}})
assert not a.receive_message(QueueUrl=other, WaitTimeSeconds=1).get('Messages')
b.delete_queue(QueueUrl=other)
assert a.get_queue_url(QueueName=name)['QueueUrl'] == url
b.delete_message(QueueUrl=url, ReceiptHandle=expired)
seen = set()
for _ in ids:
    msg, = a.receive_message(QueueUrl=url, WaitTimeSeconds=5, VisibilityTimeout=30)['Messages']
    idx = int(msg['Body'])
    assert msg['MessageId'] == ids[idx] and idx not in seen
    seen.add(idx)
    b.delete_message(QueueUrl=url, ReceiptHandle=msg['ReceiptHandle'])
assert seen == set(range(len(ids)))
assert not b.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')
a.delete_queue(QueueUrl=url)
"#
    );
    cluster.python(&script, "recovery").await;
    cluster
        .python(
            r#"
assert b.create_queue(QueueName=name)['QueueUrl'] == url
time.sleep(1)
assert not a.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')
b.delete_queue(QueueUrl=url)
"#,
            "lifecycle",
        )
        .await;
}
