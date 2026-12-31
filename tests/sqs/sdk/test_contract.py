"""Offline SDK gates. Run with each pinned SDK separately (see README)."""

import json
import os
from pathlib import Path
import unittest

import boto3
import botocore
import botocore.session


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
MODEL = botocore.session.Session().get_service_model("sqs")
CODEC = MODEL.metadata["protocol"]


class SqsContract(unittest.TestCase):
    def test_every_modeled_operation_has_a_profile(self):
        manifest = FIXTURES / "manifest.json"
        self.assertTrue(manifest.is_file(), "missing reviewed release profiles")
        contract = json.loads(manifest.read_text())
        self.assertEqual(MODEL.api_version, contract["apiVersion"])
        self.assertEqual([boto3.__version__, botocore.__version__], contract["python"][CODEC])
        actions = [op for group in contract["profiles"].values() for op in group]
        self.assertEqual(len(actions), 23)
        self.assertCountEqual(actions, MODEL.operation_names)

    def test_frozen_model_and_signed_sdk_requests(self):
        fixture = FIXTURES / f"{CODEC}.json"
        self.assertTrue(fixture.is_file(), f"missing {CODEC} model and wire snapshot")
        from snapshot import capture
        self.assertEqual(capture(), json.loads(fixture.read_text()))

    def test_throttle_retry_policy(self):
        from unittest.mock import patch

        from botocore.awsrequest import AWSResponse
        from botocore.config import Config
        from botocore.exceptions import ClientError
        from snapshot import Body, ENDPOINT

        wire = json.loads((FIXTURES / f"{CODEC}.json").read_text())
        error = wire["responses"]["RequestThrottled"]
        for attempts in (1, 2):
            config = Config(retries={"mode": "standard", "total_max_attempts": attempts})
            client = boto3.client("sqs", endpoint_url=ENDPOINT, region_name="us-east-1",
                                  aws_access_key_id="fixture", aws_secret_access_key="fixture",
                                  config=config)
            with patch.object(client._endpoint.http_session, "send") as send, patch("time.sleep"):
                send.side_effect = [AWSResponse(ENDPOINT, error["status"], error["headers"],
                                                Body(error["body"])),
                                    AWSResponse(ENDPOINT, 200, {}, Body(wire["success"]["ListQueues"]))]
                if attempts == 1:
                    with self.assertRaises(ClientError) as caught:
                        client.list_queues()
                    self.assertEqual(caught.exception.response["Error"]["Code"], "RequestThrottled")
                else:
                    self.assertEqual(client.list_queues()["ResponseMetadata"]["RetryAttempts"], 1)
                self.assertEqual(send.call_count, attempts)

    def test_reject_external_origins(self):
        from interop import origin
        for bad in ("", "https://sqs.us-east-1.amazonaws.com", "https://1.1.1.1",
                    "http://10.1.2.3", "http://localhost@127.0.0.1", "https://127.0.0.1/?x=y"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                origin(bad)
        self.assertEqual(origin("http://127.0.0.1:9324/"), "http://127.0.0.1:9324")

    def test_benchmark_gates(self):
        self.assertTrue(Path(__file__).with_name("workload.py").exists(), "missing SDK workload")
        from workload import reconcile, validate
        validate(10, 65536, 32, 1, 1)
        with self.assertRaises(ValueError):
            validate(10, 1048576, 32, 1, 1)
        reconcile({"sent"}, ["sent"], ["sent"])
        for received, removed in [([], []), (["other"], ["other"]), (["sent"], [])]:
            with self.assertRaises(AssertionError):
                reconcile({"sent"}, received, removed)

    def test_batch_replies_account_for_each_entry_once(self):
        import workload
        ok = [{"Id": "1"}, {"Id": "0"}]
        self.assertEqual(workload.batch_results({"Successful": ok}, 2), ok)
        for result in ({"Successful": ok[:1]}, {"Successful": ok[:1] * 2},
                       {"Successful": [{"Id": "0"}, {"Id": "-1"}]},
                       {"Successful": ok, "Failed": [{"Id": "1"}]}):
            with self.assertRaises(AssertionError):
                workload.batch_results(result, 2)

    def test_matrix_covers_valid_sizes_and_competing_clients(self):
        import workload
        cases = list(workload.matrix(1000))
        self.assertEqual({(c.queues, c.clients, c.batch, c.size) for c in cases
                          if c.scenario == "standard"},
                         {(q, n, b, size) for q in (1, 1000) for n in (1, 32, 256)
                          for b in (1, 10) for size in (1024, 65536, 1048576)
                          if b * size <= 1048576})
        self.assertTrue({"short", "noisy", "timers", "park", "wake"}
                        <= {c.scenario for c in cases})
        for case in cases:
            self.assertGreaterEqual(case.calls, max(case.queues, case.clients))
        with self.assertRaises(ValueError):
            list(workload.matrix(999))

    def test_ledger_rejects_duplicate_terminal_results(self):
        from workload import reconcile
        with self.assertRaises(AssertionError):
            reconcile({"a"}, ["a"], ["a", "a"])
        with self.assertRaises(AssertionError):
            reconcile({"a"}, ["a", "a"], ["a"])

    def test_large_run_requires_sizing_and_matrix_does_not_ignore_filters(self):
        from subprocess import run
        import sys
        script = Path(__file__).with_name("workload.py")
        for args, reason in [(["--matrix"], "--confirm-sized"),
                             (["--queues", "1000", "--calls", "1000"], "--confirm-sized"),
                             (["--matrix", "--dry-run", "--clients", "1"], "single-case")]:
            result = run([sys.executable, "-B", script, *args], text=True, capture_output=True,
                         env={k: v for k, v in os.environ.items() if k == "PYTHONPATH"})
            self.assertEqual(result.returncode, 2, args)
            self.assertIn(reason, result.stderr)

    def test_early_timer_and_late_delete_cannot_pass(self):
        import hashlib
        from unittest.mock import patch
        from workload import Case, Workload

        class Reader:
            def receive_message(self, **kwargs):
                msg = {"MessageId": "a", "Body": "0", "ReceiptHandle": "h",
                       "MD5OfBody": hashlib.md5(b"0", usedforsecurity=False).hexdigest(),
                       "Attributes": {"SentTimestamp": "0"}}
                return {"Messages": [msg], "ResponseMetadata": {"RetryAttempts": 0}}

            def delete_message(self, **kwargs):
                nonlocal now
                now += 1.1
                return {"ResponseMetadata": {"RetryAttempts": 0}}

        for scenario, error in [("short", "lease"), ("timers", "early")]:
            now = 0.25
            workload = Workload(Case(1, size=1, scenario=scenario), None, Reader(), ["url"])
            workload.accepted["a"] = ("url", 0, "0", 0, 0, False)
            with self.subTest(scenario=scenario), patch("workload.monotonic", lambda: now):
                with self.assertRaisesRegex(AssertionError, error):
                    workload.drain(0)
                self.assertFalse(workload.removed)

    def test_checksums(self):
        from interop import attribute_md5
        self.assertEqual(attribute_md5({"sample": {"DataType": "Binary.raw",
                                                   "BinaryValue": b"\x00\xff"}}),
                         "21c15db80a9df5e77078a7868a897f30")


if __name__ == "__main__":
    unittest.main()
