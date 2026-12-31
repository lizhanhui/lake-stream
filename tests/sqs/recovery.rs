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
    let fifo = cluster
        .python(
            r#"
url = a.create_queue(QueueName=name+'.fifo', Attributes={'FifoQueue':'true'})['QueueUrl']
def publish(i):
    return (a if i%2 else b).send_message(QueueUrl=url, MessageBody=str(i),
        MessageGroupId='one', MessageDeduplicationId=str(i))
with ThreadPoolExecutor(3) as pool:
    sent = list(pool.map(publish, range(4)))
ordered = sorted(sent, key=lambda item:int(item['SequenceNumber']))
assert len({item['SequenceNumber'] for item in ordered}) == 4
request = dict(QueueUrl=url, ReceiveRequestAttemptId='before-restart', MaxNumberOfMessages=3,
               AttributeNames=['All'], VisibilityTimeout=240)
messages = a.receive_message(**request)['Messages']
assert [m['MessageId'] for m in messages] == [m['MessageId'] for m in ordered[:3]]
assert b.receive_message(**request)['Messages'] == messages
print(json.dumps([request, messages, ordered[3]['MessageId']]))
"#,
            "recover-fifo",
        )
        .await;
    cluster
        .python(
            r#"
target = b.create_queue(QueueName=name+'-dlq')['QueueUrl']
arn = a.get_queue_attributes(QueueUrl=target, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
policy = json.dumps({'deadLetterTargetArn':arn,'maxReceiveCount':1})
assert a.create_queue(QueueName=name, Attributes={'RedrivePolicy':policy})['QueueUrl'] == url
for body in ['settled', 'pending']:
    a.send_message(QueueUrl=url, MessageBody=body)
    msg, = b.receive_message(QueueUrl=url, VisibilityTimeout=0)['Messages']
    assert msg['Body'] == body
    if body == 'settled':
        assert not a.receive_message(QueueUrl=url).get('Messages')
"#,
            "recover-dlq",
        )
        .await;
    cluster.stop().await;
    // Expire PS write receipts while every component (including the ENs) is down.
    sleep(Duration::from_secs(61)).await;
    cluster.reopen().await;
    cluster
        .python(
            r#"
target = a.get_queue_url(QueueName=name+'-dlq')['QueueUrl']
assert b.list_dead_letter_source_queues(QueueUrl=target)['queueUrls'] == [url]
assert not a.receive_message(QueueUrl=url).get('Messages')
a.delete_queue(QueueUrl=url)
seen = set()
for _ in range(2):
    msg, = b.receive_message(QueueUrl=target, AttributeNames=['All'])['Messages']
    assert msg['Attributes']['ApproximateReceiveCount'] == '2'
    assert msg['Attributes']['DeadLetterQueueSourceArn'].endswith(':'+name)
    seen.add(msg['Body'])
    a.delete_message(QueueUrl=target, ReceiptHandle=msg['ReceiptHandle'])
assert seen == {'settled','pending'} and not b.receive_message(QueueUrl=target).get('Messages')
b.delete_queue(QueueUrl=target)
"#,
            "recover-dlq",
        )
        .await;
    let replay = format!(
        r#"
request, before, last = json.loads({fifo:?})
url = request['QueueUrl']
assert b.receive_message(**request)['Messages'] == before
assert not a.receive_message(QueueUrl=url).get('Messages')
for m in reversed(before):
    a.delete_message(QueueUrl=url, ReceiptHandle=m['ReceiptHandle'])
    duplicate = b.send_message(QueueUrl=url, MessageBody=m['Body'], MessageGroupId='two',
                               MessageDeduplicationId=m['Body'])
    assert duplicate['MessageId'] == m['MessageId']
    assert duplicate['SequenceNumber'] == m['Attributes']['SequenceNumber']
remaining, = b.receive_message(QueueUrl=url, MaxNumberOfMessages=10)['Messages']
assert remaining['MessageId'] == last
a.delete_queue(QueueUrl=url)
"#
    );
    cluster.python(&replay, "recover-fifo").await;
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
