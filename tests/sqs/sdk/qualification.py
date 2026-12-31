"""Boto3 half of distributed_sqs_qualification. Only the Rust fixture drives faults."""

from datetime import timedelta
import sys
from time import monotonic, sleep
from unittest.mock import patch

from botocore.auth import get_current_datetime
from botocore.exceptions import ClientError

from interop import client, endpoints, queue
from workload import Case, Workload


def checkpoint():
    print("accepted", flush=True)
    assert sys.stdin.readline() == "recovered\n", "lost fixture before recovery"


def skew_and_stale_reply(writer, reader, url):
    for minutes in (-30, 30):
        skew = get_current_datetime() + timedelta(minutes=minutes)
        with patch("botocore.auth.get_current_datetime", return_value=skew):
            try:
                writer.send_message(QueueUrl=url, MessageBody="expired signature")
            except ClientError as exc:
                assert exc.response["Error"]["Code"] == "RequestExpired"
            else:
                raise AssertionError("accepted skewed request")

    sent = writer.send_message(QueueUrl=url, MessageBody="delayed reply")["MessageId"]
    # Hold the successful SDK response past its lease, without changing system time.
    held = 0

    def delay(**kwargs):
        nonlocal held
        start = monotonic()
        sleep(1.25)
        held = monotonic() - start

    event = "after-call.sqs.ReceiveMessage"
    reader.meta.events.register(event, delay)
    try:
        old, = reader.receive_message(QueueUrl=url, VisibilityTimeout=1)["Messages"]
    finally:
        reader.meta.events.unregister(event, delay)
    assert held > 1, "SDK did not hold the response past the lease"
    new, = writer.receive_message(QueueUrl=url, WaitTimeSeconds=5, VisibilityTimeout=30)["Messages"]
    assert old["MessageId"] == new["MessageId"] == sent
    assert old["ReceiptHandle"] != new["ReceiptHandle"]
    reader.delete_message(QueueUrl=url, ReceiptHandle=old["ReceiptHandle"])
    writer.change_message_visibility(QueueUrl=url, ReceiptHandle=new["ReceiptHandle"], VisibilityTimeout=30)
    writer.delete_message(QueueUrl=url, ReceiptHandle=new["ReceiptHandle"])
    assert not reader.receive_message(QueueUrl=url, WaitTimeSeconds=1).get("Messages")


def main():
    first, second, public = endpoints()
    writer = client(first, no_retry=True, inspect=False)
    reader = client(second, no_retry=True, inspect=False)
    with queue(writer, public) as (_, url):
        case = Case(2, batch=10, size=65536)
        Workload(case, writer, reader, [url]).run(checkpoint)
        skew_and_stale_reply(writer, reader, url)
        # Production retry policy for competing clients. The cold recovery and
        # stale reply probes above deliberately observe the first response.
        reader = client(second, inspect=False)
        for case in (Case(1, size=1 << 20), Case(4, clients=4, scenario="wake"),
                     Case(20, clients=2, scenario="noisy"), Case(4, clients=2, scenario="short"),
                     Case(4, clients=2, batch=10, scenario="timers"), Case(2, clients=2, scenario="park")):
            Workload(case, writer, reader, [url]).run()
            assert not reader.receive_message(QueueUrl=url).get("Messages"), "residual delivery"


if __name__ == "__main__":
    main()
