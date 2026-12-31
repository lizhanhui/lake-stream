"""Run bounded SQS workloads against a provisioned cluster; never a public AWS endpoint."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, dataclass
import hashlib
from itertools import product
import json
import math
from threading import Barrier, Lock
from time import monotonic, process_time, sleep, time

from interop import client, endpoints, MIB, queue


SCENARIOS = ("standard", "short", "noisy", "timers", "park", "wake")


@dataclass(frozen=True)
class Case:
    calls: int
    clients: int = 1
    queues: int = 1
    batch: int = 1
    size: int = 1024
    scenario: str = "standard"
    pause: int = 0

    def __post_init__(self):
        validate(self.batch, self.size, self.clients, self.queues, self.calls)
        if self.pause < 0:
            raise ValueError("pause must not be negative")
        if self.scenario == "noisy" and self.calls < 20:
            raise ValueError("noisy requires at least 20 sends")
        if self.scenario == "wake" and (self.batch != 1 or self.calls < self.clients or self.pause):
            raise ValueError("wake requires one entry, at least one call per client and no pause")


def matrix(calls):
    if calls < 1000:
        raise ValueError("matrix needs at least 1000 send calls per case")
    for queues, clients, batch, size in product((1, 1000), (1, 32, 256), (1, 10),
                                               (1024, 65536, MIB)):
        if batch * size <= MIB:
            yield Case(calls, clients, queues, batch, size)
    for scenario in SCENARIOS[1:]:
        yield Case(calls, clients=32, scenario=scenario)


def validate(batch, size, clients, queues, calls):
    if batch not in (1, 10) or not 1 <= size <= MIB // batch:
        raise ValueError("use 1 or 10 entries; aggregate payload cannot exceed 1 MiB")
    if not (1 <= clients <= 256 and 1 <= queues <= 1000 and queues <= calls <= 1000000):
        raise ValueError("require 1..256 clients, 1..1000 queues and queues <= calls <= 1000000")


def batch_results(response, count):
    success = response.get("Successful", [])
    assert not response.get("Failed") and len(success) == count, "partial batch"
    assert {item["Id"] for item in success} == {str(i) for i in range(count)}, "bad batch IDs"
    return success


def reconcile(accepted, received, removed):
    assert Counter(received) == Counter(accepted), "missing, duplicate or unexpected delivery"
    assert Counter(removed) == Counter(accepted), "missing, duplicate or unexpected delete"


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
        self.operations = 0
        self.retries = 0
        self.samples = defaultdict(list)

    def call(self, method, **kwargs):
        start = monotonic()
        try:
            reply = method(**kwargs)
            with self.lock:
                self.retries += reply["ResponseMetadata"]["RetryAttempts"]
                if reply.get("Failed"):
                    self.errors["partial_batch"] += 1
            return reply
        except Exception as exc:
            with self.lock:
                self.errors[type(exc).__name__] += 1
            raise
        finally:
            with self.lock:
                self.operations += 1
                self.latencies[method.__name__].append(monotonic() - start)

    def body(self, index, entry):
        # Reconstruct on delivery instead of retaining MiB-sized payloads in the ledger.
        return f"{index * self.args.batch + entry:x}".rjust(self.args.size, "x")[-self.args.size:]

    def send(self, index):
        url = self.urls[index % len(self.urls)]
        quiet = self.args.scenario == "noisy" and index % 20 == 19
        options = {}
        if self.args.scenario == "noisy":
            options["MessageGroupId"] = "quiet" if quiet else "noisy"
        if self.args.scenario == "timers":
            options["DelaySeconds"] = 1
        batch = self.args.batch
        bodies = [self.body(index, i) for i in range(batch)]
        started = monotonic()
        if batch == 1:
            reply = self.call(self.writer.send_message, QueueUrl=url, MessageBody=bodies[0], **options)
            results = [reply]
        else:
            entries = [dict(options, Id=str(i), MessageBody=body) for i, body in enumerate(bodies)]
            reply = self.call(self.writer.send_message_batch, QueueUrl=url, Entries=entries)
            results = reply.get("Successful", [])
        ack = monotonic()
        # Record even the successful subset of a failed batch before raising.
        with self.lock:
            for item in results:
                mid = item["MessageId"]
                assert mid and mid not in self.accepted, "duplicate send ID"
                self.accepted[mid] = (url, index, item.get("Id", "0"), started, ack, quiet)
        if batch > 1:
            batch_results(reply, batch)
        for item in results:
            body = bodies[int(item.get("Id", "0"))]
            assert item["MD5OfMessageBody"] == hashlib.md5(body.encode(), usedforsecurity=False).hexdigest()

    def poll(self, index, barrier):
        barrier.wait(timeout=30)
        start = monotonic()
        url = self.urls[index % len(self.urls)]
        response = self.call(self.reader.receive_message, QueueUrl=url, WaitTimeSeconds=20)
        finished = monotonic()
        messages = response.get("Messages", [])
        if self.args.scenario == "park":
            assert not messages and finished - start >= 19.5, "premature empty poll"
        else:
            assert len(messages) == 1, "parked receiver did not wake"
            return url, messages, finished, start + 30

    def settle(self, url, messages, finished, lease_deadline):
        arrival = time()
        entries = []
        for i, msg in enumerate(messages):
            mid = msg["MessageId"]
            expected, index, entry, started, ack, quiet = self.accepted[mid]
            body = self.body(index, int(entry))
            assert url == expected and msg["Body"] == body, "wrong queue or payload"
            assert msg["MD5OfBody"] == hashlib.md5(body.encode(), usedforsecurity=False).hexdigest()
            with self.lock:
                self.received.append(mid)
                if self.args.scenario == "wake" and index < self.args.clients:
                    self.samples["send_to_wake"].append(finished - started)
                else:
                    self.samples["quiet_dwell" if quiet else "dwell"].append(finished - ack)
                if self.args.scenario == "timers":
                    assert finished >= started + 1, "early timer delivery"
                    due = int(msg["Attributes"]["SentTimestamp"]) / 1000 + 1
                    self.samples["timer_lag"].append(arrival - due)
            entries.append({"Id": str(i), "ReceiptHandle": msg["ReceiptHandle"]})
        if self.args.batch == 1:
            self.call(self.reader.delete_message, QueueUrl=url, ReceiptHandle=entries[0]["ReceiptHandle"])
            successful = [0]
        else:
            reply = self.call(self.reader.delete_message_batch, QueueUrl=url, Entries=entries)
            successful = [int(item["Id"]) for item in batch_results(reply, len(entries))]
        # An expired handle can return success without removing anything. Use
        # receive start as a conservative lower bound for the claim time.
        assert monotonic() < lease_deadline, "delete exceeded the visibility lease budget"
        with self.lock:
            self.removed.extend(messages[i]["MessageId"] for i in successful)

    def drain(self, index):
        url = self.urls[index % len(self.urls)]
        remaining = self.args.batch
        deadline = monotonic() + 60
        options = {"AttributeNames": ["SentTimestamp"]} if self.args.scenario == "timers" else {}
        visibility = 1 if self.args.scenario == "short" else 30
        while remaining and monotonic() < deadline:
            lease_deadline = monotonic() + visibility
            response = self.call(self.reader.receive_message, QueueUrl=url,
                                 MaxNumberOfMessages=remaining, WaitTimeSeconds=2,
                                 VisibilityTimeout=visibility, **options)
            messages = response.get("Messages", [])
            if messages:
                self.settle(url, messages, monotonic(), lease_deadline)
                remaining -= len(messages)
        assert remaining == 0, "timed out waiting for accepted messages"

    def run(self, checkpoint=None):
        args = self.args
        start, cpu = monotonic(), process_time()
        passed = False
        try:
            with ThreadPoolExecutor(args.clients) as pool:
                first = 0
                if args.scenario in ("park", "wake"):
                    barrier = Barrier(args.clients + 1)
                    polls = [pool.submit(self.poll, i, barrier) for i in range(args.clients)]
                    barrier.wait(timeout=30)
                    if args.scenario == "wake":
                        sleep(0.25)
                        assert not any(p.done() for p in polls), "poll ended before send"
                        with ThreadPoolExecutor(args.clients) as writers:
                            list(writers.map(self.send, range(args.clients)))
                        first = args.clients
                    for poll in polls:
                        result = poll.result()
                        if result:
                            self.settle(*result)
                for start_index in range(first, args.calls, 1024):
                    list(pool.map(self.send, range(start_index, min(args.calls, start_index + 1024))))
                if checkpoint:
                    checkpoint()
                if args.pause:
                    print(json.dumps({"phase": "sent", "accepted": len(self.accepted)}), flush=True)
                    sleep(args.pause)
                for start_index in range(first, args.calls, 1024):
                    list(pool.map(self.drain, range(start_index, min(args.calls, start_index + 1024))))
                if args.scenario == "short":
                    # Include the two-clock expiry guard (2 x 250 ms).
                    sleep(1.5)
                    for url in self.urls:
                        check = self.call(self.reader.receive_message, QueueUrl=url, WaitTimeSeconds=0)
                        assert not check.get("Messages"), "residual delivery after short lease"
            reconcile(set(self.accepted), self.received, self.removed)
            assert len(self.accepted) == args.calls * args.batch
            passed = True
        finally:
            elapsed = monotonic() - start
            operations = max(1, self.operations)
            print(json.dumps({"config": asdict(args), "passed": passed, "seconds": elapsed,
                              "client_cpu_seconds": process_time() - cpu,
                              "accepted": len(self.accepted), "delivered": len(self.received),
                              "deleted": len(self.removed), "operations": self.operations,
                              "sdk_retries": self.retries,
                              "unreconciled": len(set(self.accepted).difference(self.removed)),
                              "messages_per_sec": len(self.removed) / elapsed,
                              "payload_bytes_per_operation": len(self.removed) * args.size / operations,
                              "errors": dict(self.errors), "error_rate": sum(self.errors.values()) / operations,
                              "latency_ms": {name: percentiles(values) for name, values in
                                             (self.latencies | self.samples).items()}}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--queues", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--calls", type=int, help="total send calls per case (default 100; matrix 1000)")
    parser.add_argument("--size", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--batch", type=int, default=argparse.SUPPRESS)
    parser.add_argument("--scenario", choices=SCENARIOS, default=argparse.SUPPRESS)
    parser.add_argument("--pause", type=int, default=argparse.SUPPRESS, help="seconds between phases for external faults")
    parser.add_argument("--matrix", action="store_true", help="run all P9 capacity cases")
    parser.add_argument("--dry-run", action="store_true", help="print sizing without connecting")
    parser.add_argument("--confirm-sized", action="store_true", help="confirm capacity for 1000 queues")
    parser.add_argument("--no-retry", action="store_true")
    args = parser.parse_args()
    options = {k: v for k, v in vars(args).items() if k in
               ("clients", "queues", "size", "batch", "scenario", "pause")}
    if args.matrix and options:
        parser.error("--matrix cannot be combined with single-case options")
    try:
        if args.matrix:
            cases = list(matrix(1000 if args.calls is None else args.calls))
        else:
            cases = [Case(100 if args.calls is None else args.calls, **options)]
    except ValueError as error:
        parser.error(str(error))
    if args.dry_run:
        for case in cases:
            print(json.dumps(asdict(case) | {"payload_bytes": case.calls * case.batch * case.size}))
        return
    if any(case.queues == 1000 for case in cases) and not args.confirm_sized:
        parser.error("review --dry-run and pass --confirm-sized for 1000 queues")
    first, second, public = endpoints()
    writer = client(first, inspect=False, no_retry=args.no_retry)
    reader = client(second, inspect=False, no_retry=args.no_retry)
    for case in cases:
        with ExitStack() as stack:
            urls = [stack.enter_context(queue(writer, public))[1] for _ in range(case.queues)]
            Workload(case, writer, reader, urls).run()


if __name__ == "__main__":
    main()
