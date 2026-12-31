"""Black-box acceptance gates for an isolated Lake SQS endpoint."""

import argparse
from contextlib import contextmanager, ExitStack
import hashlib
import json
from ipaddress import ip_address, ip_network
import os
import re
import time
from urllib.parse import urlsplit
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ReadTimeoutError


if not __debug__:
    raise RuntimeError("SDK assertions require Python without -O")

MIB = 1 << 20
REGION = os.getenv("LAKE_SQS_REGION", "us-east-1")
BODY = "lake + 水\r\n<&>"
ATTRS = {"sample": {"DataType": "Binary.raw", "BinaryValue": b"\x00\xff"},
         "lake.test": {"DataType": "String", "StringValue": BODY},
         "price": {"DataType": "Number", "StringValue": "0001.2300"}}


def origin(value):
    url = urlsplit(value)
    host = url.hostname or ""
    if (not host or url.username is not None or url.path not in ("", "/") or url.query
            or url.fragment or url.port == 0 or url.scheme not in ("http", "https")):
        raise ValueError("expected an isolated SQS origin")
    try:
        address = ip_address(host)
    except ValueError:
        loopback = host == "localhost"
        isolated = host.endswith((".test", ".svc.cluster.local")) and re.fullmatch(r"[a-z0-9.-]+", host)
    else:
        loopback = address.is_loopback
        isolated = any(address in ip_network(cidr) for cidr in (
            "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))
    if not loopback and not (isolated and url.scheme == "https"):
        raise ValueError("use loopback or a private TLS test origin")
    return value.rstrip("/")


def endpoints():
    first = origin(os.environ["LAKE_SQS_ENDPOINT"])
    second = origin(os.getenv("LAKE_SQS_ENDPOINT_B", first))
    public = origin(os.getenv("LAKE_SQS_ORIGIN", first))
    return first, second, public


def check_url(url, public, name):
    assert re.fullmatch(re.escape(public) + r"/[0-9]{12}/" + re.escape(name), url), "invalid QueueUrl"


def client(endpoint, *, no_retry=False, timeout=30, other=False, inspect=True):
    prefix = "LAKE_SQS_OTHER_" if other else "LAKE_SQS_"
    key = os.environ[prefix + "ACCESS_KEY_ID"]
    secret = os.environ[prefix + "SECRET_ACCESS_KEY"]
    if not key or not secret:
        raise ValueError("dedicated SQS test credentials are required")
    options = {"retries": {"total_max_attempts": 1}} if no_retry else {}
    config = Config(connect_timeout=5, read_timeout=timeout, proxies={}, **options)
    sqs = boto3.client("sqs", endpoint_url=origin(endpoint), region_name=REGION, config=config,
                       aws_access_key_id=key, aws_secret_access_key=secret,
                       aws_session_token=os.getenv(prefix + "SESSION_TOKEN"))
    codec = sqs.meta.service_model.metadata["protocol"]
    query = codec == "query"
    if not inspect:
        return sqs
    seen = set()

    def check_request(request, event_name, **kwargs):
        assert request.method == "POST" and request.url == endpoint + "/"
        action = event_name.split(".")[-1]
        auth = request.headers["Authorization"].decode()
        assert auth.startswith("AWS4-HMAC-SHA256 ") and f"/{REGION}/sqs/aws4_request" in auth
        signed = auth.split("SignedHeaders=")[1].split(",")[0].split(";")
        assert {"host", "content-type", "x-amz-date"} <= set(signed)
        media = request.headers["Content-Type"].decode().split(";")[0]
        if query:
            assert media == "application/x-www-form-urlencoded"
            assert request.body.startswith(f"Action={action}&Version=2012-11-05")
        else:
            assert media == "application/x-amz-json-1.0" and "x-amz-target" in signed
            assert request.headers["X-Amz-Target"].decode() == "AmazonSQS." + action
            assert request.headers["x-amzn-query-mode"] == b"true"

    def check_response(http_response, parsed, model, **kwargs):
        request_id = parsed["ResponseMetadata"]["RequestId"]
        assert request_id and request_id not in seen
        seen.add(request_id)
        assert request_id == http_response.headers["x-amzn-requestid"]
        if query:
            assert "xml" in http_response.headers["Content-Type"]
            assert request_id.encode() in http_response.content
        else:
            assert http_response.headers["Content-Type"].startswith("application/x-amz-json-1.0")
            if http_response.status_code == 200 and model.output_shape is None:
                assert not http_response.content

    sqs.meta.events.register("before-send.sqs", check_request)
    sqs.meta.events.register("after-call.sqs", check_response)
    return sqs


@contextmanager
def queue(sqs, public, name=None, **options):
    name = name or os.getenv("LAKE_SQS_QUEUE_PREFIX", "lake-sdk-") + uuid4().hex
    url = sqs.create_queue(QueueName=name, **options)["QueueUrl"]
    check_url(url, public, name)
    try:
        yield name, url
    finally:
        sqs.delete_queue(QueueUrl=url)


def attribute_md5(attributes):
    digest = hashlib.md5(usedforsecurity=False)
    for name, attr in sorted(attributes.items()):
        binary = "BinaryValue" in attr
        raw = attr["BinaryValue"] if binary else attr["StringValue"].encode()
        for data in (name.encode(), attr["DataType"].encode()):
            digest.update(len(data).to_bytes(4, "big") + data)
        digest.update(bytes([2 if binary else 1]))
        digest.update(len(raw).to_bytes(4, "big") + raw)
    return digest.hexdigest()


def smoke(a, b, public):
    with queue(a, public) as (name, url):
        time.sleep(1)
        assert b.get_queue_url(QueueName=name)["QueueUrl"] == url
        sent = a.send_message(QueueUrl=url, MessageBody=BODY, MessageAttributes=ATTRS)
        assert sent["MD5OfMessageBody"] == hashlib.md5(BODY.encode(), usedforsecurity=False).hexdigest()
        assert sent["MD5OfMessageAttributes"] == attribute_md5(ATTRS)
        msg, = b.receive_message(QueueUrl=url, WaitTimeSeconds=10, AttributeNames=["All"],
                                 MessageAttributeNames=["All"])["Messages"]
        assert msg["MessageId"] == sent["MessageId"] and msg["Body"] == BODY
        assert msg["MD5OfBody"] == sent["MD5OfMessageBody"]
        assert msg["MessageAttributes"]["sample"] == ATTRS["sample"]
        assert msg["MessageAttributes"]["price"]["StringValue"] == "1.23"
        assert msg["MD5OfMessageAttributes"] == attribute_md5(msg["MessageAttributes"])
        assert msg["Attributes"]["ApproximateReceiveCount"] == "1"
        handle = msg["ReceiptHandle"]
        a.change_message_visibility(QueueUrl=url, ReceiptHandle=handle, VisibilityTimeout=45)
        b.delete_message(QueueUrl=url, ReceiptHandle=handle)
        assert not a.receive_message(QueueUrl=url, WaitTimeSeconds=1).get("Messages")


@contextmanager
def rejected(*codes, status=400):
    try:
        yield
    except ClientError as error:
        code = error.response["Error"]["Code"].removeprefix("AWS.SimpleQueueService.")
        assert code in codes, code
        assert error.response["ResponseMetadata"]["HTTPStatusCode"] == status
    else:
        raise AssertionError(f"expected {codes}")


def standard(a, b, public):
    smoke(a, b, public)
    query = a.meta.service_model.metadata["protocol"] == "query"
    try:
        a.get_queue_url(QueueName="lake-sdk-" + uuid4().hex)
    except a.exceptions.QueueDoesNotExist as error:
        assert error.response["Error"]["Code"] == "AWS.SimpleQueueService.NonExistentQueue"
    else:
        raise AssertionError("expected typed QueueDoesNotExist")
    with queue(a, public, tags={"suite": "sdk"}) as (name, url):
        assert b.list_queue_tags(QueueUrl=url)["Tags"] == {"suite": "sdk"}
        b.tag_queue(QueueUrl=url, Tags={"suite": "update", "keep": "水"})
        a.untag_queue(QueueUrl=url, TagKeys=["suite"])
        assert b.list_queue_tags(QueueUrl=url)["Tags"] == {"keep": "水"}
        assert a.list_queues(QueueNamePrefix=name)["QueueUrls"] == [url]
        b.set_queue_attributes(QueueUrl=url, Attributes={"VisibilityTimeout": "41"})
        attrs = a.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
        assert attrs["VisibilityTimeout"] == "41" and attrs["SqsManagedSseEnabled"] == "false"
        a.send_message(QueueUrl=url, MessageBody=BODY, MessageAttributes=ATTRS)
        msg, = b.receive_message(QueueUrl=url, WaitTimeSeconds=5,
                                 MessageAttributeNames=["lake.*"])["Messages"]
        assert msg["MessageAttributes"] == {"lake.test": ATTRS["lake.test"]}
        assert msg["MD5OfMessageAttributes"] == attribute_md5(msg["MessageAttributes"])
        assert not msg.get("Attributes")
        with rejected("ReceiptHandleIsInvalid", status=404 if query else 400):
            b.delete_message(QueueUrl=url, ReceiptHandle="bad-handle")
        a.purge_queue(QueueUrl=url)
        with rejected("PurgeQueueInProgress", status=403 if query else 400):
            b.purge_queue(QueueUrl=url)

    with queue(a, public) as (_, url):
        entries = [{"Id": str(i), "MessageBody": BODY} for i in range(11)]
        for count, code in [(0, "EmptyBatchRequest"), (11, "TooManyEntriesInBatchRequest")]:
            with rejected(code):
                a.send_message_batch(QueueUrl=url, Entries=entries[:count])
        with rejected("BatchEntryIdsNotDistinct"):
            a.send_message_batch(QueueUrl=url, Entries=entries[:1] * 2)
        with rejected("BatchRequestTooLong"):
            a.send_message_batch(QueueUrl=url, Entries=[{"Id": "big", "MessageBody": "x" * MIB},
                                                        entries[0]])
        for count in (1, 10):
            response = a.send_message_batch(QueueUrl=url, Entries=entries[:count])
            assert len(response["Successful"]) == count and not response.get("Failed")
        result = b.send_message_batch(QueueUrl=url, Entries=[entries[0], dict(entries[1], DelaySeconds=901)])
        assert [item["Id"] for item in result["Successful"]] == ["0"]
        assert result["Failed"][0]["Id"] == "1" and result["Failed"][0]["SenderFault"]
        receipt = a.receive_message(QueueUrl=url, WaitTimeSeconds=5)["Messages"][0]["ReceiptHandle"]
        handles = [{"Id": "ok", "ReceiptHandle": receipt}, {"Id": "bad", "ReceiptHandle": "bad"}]
        for op, batch in [(b.change_message_visibility_batch,
                           [dict(h, VisibilityTimeout=30) for h in handles]), (a.delete_message_batch, handles)]:
            result = op(QueueUrl=url, Entries=batch)
            assert result["Successful"] == [{"Id": "ok"}] and result["Failed"][0]["Id"] == "bad"

    with queue(a, public) as (_, url):
        for size in (MIB - 1, MIB):
            payload = "水" * (size // 3) + "+" * (size % 3)
            a.send_message(QueueUrl=url, MessageBody=payload)
            msg, = b.receive_message(QueueUrl=url, WaitTimeSeconds=5)["Messages"]
            assert msg["Body"] == payload
            a.delete_message(QueueUrl=url, ReceiptHandle=msg["ReceiptHandle"])
        with rejected("InvalidParameterValue"):
            a.send_message(QueueUrl=url, MessageBody="+" * (MIB + 1))
        # Decoded size includes name, custom type, binary value and body, not base64/form expansion.
        payload = b"\xfb" * (MIB - len("sampleBinary.rawx"))
        binary = {"sample": {"DataType": "Binary.raw", "BinaryValue": payload}}
        sent = a.send_message(QueueUrl=url, MessageBody="x", MessageAttributes=binary)
        assert sent["MD5OfMessageAttributes"] == attribute_md5(binary)
        with rejected("InvalidParameterValue"):
            a.send_message(QueueUrl=url, MessageBody="xx", MessageAttributes=binary)
        for count in (10, 11, 100, 101):
            attrs = {f"k{i}": ATTRS["sample"] for i in range(count)}
            if count == 101:
                with rejected("InvalidParameterValue"):
                    a.send_message(QueueUrl=url, MessageBody=BODY, MessageAttributes=attrs)
            else:
                sent = a.send_message(QueueUrl=url, MessageBody=BODY, MessageAttributes=attrs)
                assert sent["MD5OfMessageAttributes"] == attribute_md5(attrs)


def fifo(a, b, public):
    name = "lake-sdk-" + uuid4().hex + ".fifo"
    config = {"FifoQueue": "true", "ContentBasedDeduplication": "true",
              "DeduplicationScope": "queue", "FifoThroughputLimit": "perQueue"}
    with rejected("InvalidAttributeValue"):
        a.create_queue(QueueName=name)
    with rejected("InvalidAttributeValue"):
        a.create_queue(QueueName=name[:-5], Attributes=config)
    with queue(a, public, name, Attributes=config) as (_, url):
        assert b.get_queue_url(QueueName=name)["QueueUrl"] == url
        assert b.list_queues(QueueNamePrefix=name)["QueueUrls"] == [url]
        attrs = a.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
        assert all(attrs[k] == v for k, v in config.items())
        with rejected("MissingParameter"):
            a.send_message(QueueUrl=url, MessageBody=BODY)
        with rejected("InvalidParameterValue"):
            a.send_message(QueueUrl=url, MessageBody=BODY, MessageGroupId="g", DelaySeconds=0)
        sent = a.send_message(QueueUrl=url, MessageBody=BODY, MessageGroupId="g")
        duplicate = b.send_message(QueueUrl=url, MessageBody=BODY, MessageGroupId="other")
        assert duplicate["MessageId"] == sent["MessageId"]
        assert duplicate["SequenceNumber"] == sent["SequenceNumber"]
        entries = [dict(Id=str(i), MessageBody=str(i), MessageGroupId="g",
                        MessageDeduplicationId=f"dedup-{i}") for i in range(1, 4)]
        result = b.send_message_batch(QueueUrl=url, Entries=entries + [entries[0] | {"Id": "dup"}])
        assert not result.get("Failed")
        results = result["Successful"]
        assert [x["Id"] for x in results] == ["1", "2", "3", "dup"]
        assert results[0]["MessageId"] == results[-1]["MessageId"]
        seq = [int(x["SequenceNumber"]) for x in [sent, *results[:3]]]
        assert seq == sorted(set(seq))
        request = dict(QueueUrl=url, ReceiveRequestAttemptId="attempt/1", VisibilityTimeout=30,
                       MaxNumberOfMessages=3, AttributeNames=["All"])
        first = a.receive_message(**request)["Messages"]
        assert [m["Body"] for m in first] == [BODY, "1", "2"]
        assert [int(m["Attributes"]["SequenceNumber"]) for m in first] == seq[:3]
        assert first[0]["Attributes"]["MessageDeduplicationId"] == hashlib.sha256(BODY.encode()).hexdigest()
        assert first[1]["Attributes"]["MessageDeduplicationId"] == "dedup-1"
        assert b.receive_message(**request)["Messages"] == first
        assert not b.receive_message(QueueUrl=url).get("Messages")
        b.delete_message(QueueUrl=url, ReceiptHandle=first[1]["ReceiptHandle"])
        with rejected("InvalidParameterValue"):
            a.receive_message(**request)
        a.change_message_visibility(QueueUrl=url, ReceiptHandle=first[2]["ReceiptHandle"], VisibilityTimeout=0)
        assert not a.receive_message(QueueUrl=url).get("Messages")
        b.delete_message(QueueUrl=url, ReceiptHandle=first[0]["ReceiptHandle"])
        rest = b.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
        assert [m["Body"] for m in rest] == ["2", "3"]
        a.purge_queue(QueueUrl=url)
        again = b.send_message(QueueUrl=url, MessageBody=BODY, MessageGroupId="g")
        assert again["MessageId"] == sent["MessageId"]
        assert not a.receive_message(QueueUrl=url).get("Messages")
        new = a.send_message(QueueUrl=url, MessageBody=BODY, MessageGroupId="g", MessageDeduplicationId="next")
        assert int(new["SequenceNumber"]) > seq[-1]


def dlq(a, b, public):
    for fifo_queue in (False, True):
        suffix = ".fifo" if fifo_queue else ""
        attrs = {"FifoQueue": "true"} if fifo_queue else {}
        name = "lake-sdk-" + uuid4().hex
        with ExitStack() as stack:
            _, target = stack.enter_context(queue(a, public, name + "-dlq" + suffix, Attributes=attrs))
            target_arn = b.get_queue_attributes(QueueUrl=target, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
            foreign = target_arn.rsplit(":", 1)[0] + ":outside-prefix" + suffix
            with rejected("AccessDenied", status=403):
                b.set_queue_attributes(QueueUrl=target, Attributes={
                    "RedrivePolicy": json.dumps({"deadLetterTargetArn": foreign})})
            policy = {"deadLetterTargetArn": target_arn, "maxReceiveCount": "1"}
            attrs = attrs | {"RedrivePolicy": json.dumps(policy)}
            _, source = stack.enter_context(queue(b, public, name + suffix, Attributes=attrs))
            source_arn = a.get_queue_attributes(QueueUrl=source, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
            assert b.list_dead_letter_source_queues(QueueUrl=target)["queueUrls"] == [source]
            args = {"MessageGroupId": "item", "MessageDeduplicationId": "original"} if fifo_queue else {}
            sent = a.send_message(QueueUrl=source, MessageBody=BODY, MessageAttributes=ATTRS, **args)
            first, = b.receive_message(QueueUrl=source, VisibilityTimeout=0)["Messages"]
            assert first["MessageId"] == sent["MessageId"]
            assert not a.receive_message(QueueUrl=source).get("Messages")
            msg, = b.receive_message(QueueUrl=target, AttributeNames=["All"], MessageAttributeNames=["All"])["Messages"]
            assert msg["Attributes"]["DeadLetterQueueSourceArn"] == source_arn
            assert msg["Attributes"]["ApproximateReceiveCount"] == "2"
            expected = ATTRS | {"price": {"DataType": "Number", "StringValue": "1.23"}}
            assert msg["Body"] == BODY and msg["MessageAttributes"] == expected
            assert msg["MD5OfMessageAttributes"] == attribute_md5(expected)
            if fifo_queue:
                assert msg["Attributes"]["MessageDeduplicationId"] == sent["MessageId"]
            a.delete_message(QueueUrl=target, ReceiptHandle=msg["ReceiptHandle"])
            b.set_queue_attributes(QueueUrl=source, Attributes={"RedrivePolicy": ""})
            assert not a.list_dead_letter_source_queues(QueueUrl=target).get("queueUrls")


def isolation(a, b, public):
    other = client(b.meta.endpoint_url, other=True)
    with queue(a, public) as (name, url):
        assert not other.list_queues(QueueNamePrefix=name).get("QueueUrls")
        with rejected("AccessDenied", status=403):
            other.receive_message(QueueUrl=url, WaitTimeSeconds=1)
        impatient = client(b.meta.endpoint_url, no_retry=True, timeout=1)
        try:
            impatient.receive_message(QueueUrl=url, WaitTimeSeconds=20)
        except ReadTimeoutError:
            pass
        else:
            raise AssertionError("empty long poll returned before disconnect")
        sent = a.send_message(QueueUrl=url, MessageBody=BODY)
        msg, = b.receive_message(QueueUrl=url, WaitTimeSeconds=3)["Messages"]
        assert msg["MessageId"] == sent["MessageId"], "disconnected poll claimed a message"


def pagination(a, b, public):
    prefix = "lake-sdk-" + uuid4().hex + "-"
    with ExitStack() as stack:
        expected = {stack.enter_context(queue(a, public, f"{prefix}{i:04}"))[1] for i in range(1001)}
        first = a.list_queues(QueueNamePrefix=prefix, MaxResults=1000)
        assert len(first["QueueUrls"]) == 1000
        last = b.list_queues(QueueNamePrefix=prefix, MaxResults=1000, NextToken=first["NextToken"])
        assert len(last["QueueUrls"]) == 1 and not last.get("NextToken")
        assert set(first["QueueUrls"] + last["QueueUrls"]) == expected


if __name__ == "__main__":
    gates = {gate.__name__: gate for gate in (smoke, standard, fifo, dlq, isolation, pagination)}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gate", choices=gates)
    parser.add_argument("--no-retry", action="store_true")
    args = parser.parse_args()
    first, second, public = endpoints()
    gates[args.gate](client(first, no_retry=args.no_retry), client(second, no_retry=args.no_retry), public)
    print(f"{args.gate}: passed (boto3 {boto3.__version__})")
