"""Offline SDK gates. Run with each pinned SDK separately (see README)."""

import json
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

    def test_checksums(self):
        from interop import attribute_md5
        self.assertEqual(attribute_md5({"sample": {"DataType": "Binary.raw",
                                                   "BinaryValue": b"\x00\xff"}}),
                         "21c15db80a9df5e77078a7868a897f30")


if __name__ == "__main__":
    unittest.main()
