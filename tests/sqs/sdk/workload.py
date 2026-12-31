"""Run one bounded SQS workload against a provisioned cluster; never a public AWS endpoint."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import math
from threading import Lock
from time import monotonic, process_time, sleep

from interop import client, endpoints, MIB, queue


def validate(batch, size, clients, queues, calls):
    if batch not in (1, 10) or not 1 <= size <= MIB // batch:
        raise ValueError("use 1 or 10 entries; aggregate payload cannot exceed 1 MiB")
    if not (1 <= clients <= 256 and 1 <= queues <= 1000 and queues <= calls <= 1000000):
        raise ValueError("require 1..256 clients, 1..1000 queues and queues <= calls <= 1000000")


def reconcile(accepted, received, removed):
    assert accepted == set(received), "unexplained delivery loss or unexpected message IDs"
    assert accepted == set(removed), "not all accepted messages were acknowledged by delete"


def percentiles(samples):
    ordered = sorted(samples)
    return {f"p{p}": round(ordered[math.ceil(p * len(ordered) / 100) - 1] * 1000, 3)
            for p in (50, 95, 99)}


class Workload:
    def __init__(self, args, writer, reader, urls):
        self.args = args
        self.writer = writer
        self.reader = reader
        self.urls = urls
        self.lock = Lock()
        self.latencies = defaultdict(list)
        self.errors = Counter()
        self.accepted = {}
        self.received = []
        self.removed = []
        self.body = "x" * args.size
        self.digest = hashlib.md5(self.body.encode(), usedforsecurity=False).hexdigest()

    def call(self, method, **kwargs):
        start = monotonic()
        try:
            return method(**kwargs)
        except Exception as exc:
            with self.lock:
                self.errors[type(exc).__name__] += 1
            raise
        finally:
            with self.lock:
                self.latencies[method.__name__].append(monotonic() - start)

    def send(self, index):
        url = self.urls[index % len(self.urls)]
        entry = {"MessageBody": self.body}
        quiet = self.args.scenario == "noisy" and index % 20 == 19
        if self.args.scenario == "noisy":
            entry["MessageGroupId"] = "quiet" if quiet else "noisy"
        if self.args.scenario == "timers":
            entry["DelaySeconds"] = 1
        if self.args.batch == 1:
            results = [self.call(self.writer.send_message, QueueUrl=url, **entry)]
        else:
            entries = [dict(entry, Id=str(i)) for i in range(self.args.batch)]
            result = self.call(self.writer.send_message_batch, QueueUrl=url, Entries=entries)
            results = result.get("Successful", [])
        with self.lock:
            for item in results:
                mid = item["MessageId"]
                assert mid not in self.accepted
                self.accepted[mid] = (url, monotonic(), quiet)
                assert item["MD5OfMessageBody"] == self.digest
            assert len(results) == self.args.batch, "partial send batch"

    def park(self, index):
        start = monotonic()
        response = self.call(self.reader.receive_message,
                             QueueUrl=self.urls[index % len(self.urls)], WaitTimeSeconds=20)
        assert not response.get("Messages") and monotonic() - start >= 19.5

    def drain(self, index):
        url = self.urls[index % len(self.urls)]
        remaining = self.args.batch
        deadline = monotonic() + 60
        while remaining and monotonic() < deadline:
            response = self.call(self.reader.receive_message, QueueUrl=url,
                                 MaxNumberOfMessages=remaining, WaitTimeSeconds=2,
                                 VisibilityTimeout=1 if self.args.scenario == "short" else 30)
            messages = response.get("Messages", [])
            if not messages:
                continue
            entries = []
            for i, msg in enumerate(messages):
                mid = msg["MessageId"]
                expected, start, quiet = self.accepted[mid]
                assert url == expected and msg["Body"] == self.body and msg["MD5OfBody"] == self.digest
                with self.lock:
                    self.received.append(mid)
                    self.latencies["quiet_dwell" if quiet else "dwell"].append(monotonic() - start)
                entries.append({"Id": str(i), "ReceiptHandle": msg["ReceiptHandle"]})
            if self.args.batch == 1:
                self.call(self.reader.delete_message, QueueUrl=url, ReceiptHandle=entries[0]["ReceiptHandle"])
                successful = [0]
            else:
                result = self.call(self.reader.delete_message_batch, QueueUrl=url, Entries=entries)
                successful = [int(item["Id"]) for item in result.get("Successful", [])]
            with self.lock:
                self.removed.extend(messages[i]["MessageId"] for i in successful)
            assert len(successful) == len(messages), "partial delete batch"
            remaining -= len(messages)
        assert remaining == 0, "timed out waiting for accepted messages"

    def run(self):
        args = self.args
        start, cpu = monotonic(), process_time()
        try:
            with ThreadPoolExecutor(args.clients) as pool:
                if args.scenario == "park":
                    list(pool.map(self.park, range(args.clients)))
                list(pool.map(self.send, range(args.calls)))
                if args.pause:
                    print("Send phase complete; pausing before reads", flush=True)
                    sleep(args.pause)
                list(pool.map(self.drain, range(args.calls)))
            reconcile(set(self.accepted), self.received, self.removed)
        finally:
            elapsed = monotonic() - start
            operations = sum(len(samples) for name, samples in self.latencies.items()
                             if not name.endswith("dwell"))
            print(json.dumps({"config": vars(args), "seconds": elapsed,
                              "client_cpu_seconds": process_time() - cpu,
                              "accepted": len(self.accepted), "delivered": len(self.received),
                              "deleted": len(self.removed),
                              "unreconciled": len(set(self.accepted).difference(self.removed)),
                              "messages_per_sec": len(self.removed) / elapsed,
                              "payload_bytes_per_operation": len(self.removed) * args.size / max(1, operations),
                              "errors": dict(self.errors), "error_rate": sum(self.errors.values()) / max(1, operations),
                              "latency_ms": {name: percentiles(values) for name, values in self.latencies.items()}}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, default=1)
    parser.add_argument("--queues", type=int, default=1)
    parser.add_argument("--calls", type=int, default=100, help="total send calls, not per client")
    parser.add_argument("--size", type=int, default=1024)
    parser.add_argument("--batch", type=int, default=1)
    parser.add_argument("--scenario", choices=["standard", "short", "noisy", "timers", "park"], default="standard")
    parser.add_argument("--pause", type=int, default=0, help="seconds between phases for external cold-read/failure tests")
    args = parser.parse_args()
    validate(args.batch, args.size, args.clients, args.queues, args.calls)
    if args.pause < 0:
        parser.error("pause must not be negative")
    first, second, public = endpoints()
    writer, reader = client(first, inspect=False), client(second, inspect=False)
    with ExitStack() as stack:
        urls = [stack.enter_context(queue(writer, public))[1] for _ in range(args.queues)]
        Workload(args, writer, reader, urls).run()


if __name__ == "__main__":
    main()
