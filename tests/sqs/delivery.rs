use crate::helpers::Cluster;

pub(super) async fn exercise(cluster: &Cluster) {
    cluster.python(r#"
assert a.create_queue(QueueName=name)['QueueUrl'] == url
time.sleep(1)
sent = a.send_message(QueueUrl=url, MessageBody='one live lease')['MessageId']
def receive(client):
    return client.receive_message(QueueUrl=url, WaitTimeSeconds=1, VisibilityTimeout=45).get('Messages', [])
with ThreadPoolExecutor(2) as pool:
    messages = sum(pool.map(receive, [a, b]), [])
assert [m['MessageId'] for m in messages] == [sent]
old = messages[0]['ReceiptHandle']
b.change_message_visibility(QueueUrl=url, ReceiptHandle=old, VisibilityTimeout=0)
msg, = receive(a)
assert msg['MessageId'] == sent and msg['ReceiptHandle'] != old
current = msg['ReceiptHandle']
expect(('MessageNotInflight','ReceiptHandleIsInvalid'),
       b.change_message_visibility, QueueUrl=url, ReceiptHandle=old, VisibilityTimeout=60)
b.delete_message(QueueUrl=url, ReceiptHandle=old)
a.change_message_visibility(QueueUrl=url, ReceiptHandle=current, VisibilityTimeout=0)
again, = receive(b)
assert again['MessageId'] == sent
a.delete_message(QueueUrl=url, ReceiptHandle=again['ReceiptHandle'])
assert not receive(b)
# Park on one broker, publish through the other; callers must not share a lease.
with ThreadPoolExecutor(4) as pool:
    parked = [pool.submit(receive, b) for _ in range(4)]
    time.sleep(0.2)
    sent = a.send_message(QueueUrl=url, MessageBody='remote wake')['MessageId']
    messages = [m for job in parked for m in job.result()]
assert [m['MessageId'] for m in messages] == [sent]
a.delete_message(QueueUrl=url, ReceiptHandle=messages[0]['ReceiptHandle'])
expanded = '\n' * (1 << 20)
large = b.send_message(QueueUrl=url, MessageBody=expanded)
msg, = receive(a)
assert msg['MessageId'] == large['MessageId'] and msg['Body'] == expanded
b.delete_message(QueueUrl=url, ReceiptHandle=msg['ReceiptHandle'])
a.send_message(QueueUrl=url, MessageBody='retired', DelaySeconds=1)
b.purge_queue(QueueUrl=url)
a.send_message(QueueUrl=url, MessageBody='survivor')
time.sleep(2)
msg, = receive(b)
assert msg['Body'] == 'survivor'
assert not receive(a)
b.delete_queue(QueueUrl=url)
"#, "delivery").await;
}
