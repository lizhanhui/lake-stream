"""Generate reviewed fixtures from a pinned local SDK without opening a socket."""

from datetime import datetime
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import boto3
import botocore.auth
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.loaders import Loader


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
ENDPOINT = "http://127.0.0.1:9324"
QUEUE = ENDPOINT + "/123456789012/demo"


def model():
    source = Loader().load_data("sqs/2012-11-05/service-2")
    encoded = json.dumps(source, sort_keys=True, separators=(",", ":")).encode()
    result = {"canonicalModelSha256": hashlib.sha256(encoded).hexdigest(),
              "protocol": source["metadata"]["protocol"], "operations": {}}
    for action, op in source["operations"].items():
        fields = {}
        for key in ("input", "output"):
            shape = source["shapes"][op[key]["shape"]] if key in op else {}
            fields[key] = ",".join(sorted(shape.get("members", {})))
        fields["errors"] = ",".join(sorted(err["shape"] for err in op.get("errors", [])))
        result["operations"][action] = fields
    return result


class Body:
    def __init__(self, data):
        self.data = data

    def stream(self):
        yield self.data.encode()


def capture():
    result = model()
    query = result["protocol"] == "query"
    contract = json.loads((FIXTURES / "manifest.json").read_text())
    # Public, synthetic signing input, used only by the in-memory transport.
    client = boto3.client("sqs", region_name="us-east-1", endpoint_url=ENDPOINT,
                          aws_access_key_id="fixture", aws_secret_access_key="fixture",
                          config=Config(retries={"total_max_attempts": 1}))
    requests = result["requests"] = []
    errors = result["responses"] = {}
    current = None

    def transport(request, **kwargs):
        headers = {k.lower(): v.decode() for k, v in request.headers.items()
                   if k.lower() in ("content-type", "x-amz-target", "x-amz-date",
                                    "x-amzn-query-mode", "authorization")}
        body = request.body
        requests.append({"method": request.method, "url": request.url, "headers": headers,
                         "body": body.decode() if isinstance(body, bytes) else body})
        if current is None:
            action = "ListQueues" if len(requests) == 1 else "SendMessage"
            data = {} if action == "ListQueues" else {"MessageId": "fixture-message"}
            if query:
                member = "" if not data else "<MessageId>fixture-message</MessageId>"
                payload = (f'<{action}Response xmlns="http://queue.amazonaws.com/doc/2012-11-05/">'
                           f"<{action}Result>{member}</{action}Result>"
                           "<ResponseMetadata><RequestId>fixture-id</RequestId></ResponseMetadata>"
                           f"</{action}Response>")
            else:
                payload = json.dumps(data)
            result.setdefault("success", {})[action] = payload
            return AWSResponse(request.url, 200, {"x-amzn-requestid": "fixture-id"}, Body(payload))
        legacy, json_status, query_status = contract["errors"][current]
        response = {"x-amzn-requestid": "fixture-id"}
        if query:
            payload = (f"<ErrorResponse><Error><Type>Sender</Type><Code>{legacy}</Code>"
                       "<Message>example</Message></Error><RequestId>fixture-id</RequestId></ErrorResponse>")
        else:
            response["x-amzn-query-error"] = legacy + ";Sender"
            payload = json.dumps({"__type": "com.amazonaws.sqs#" + current, "message": "example"})
        status = query_status if query else json_status
        errors[current] = {"status": status, "headers": response, "body": payload}
        return AWSResponse(request.url, status, response, Body(payload))

    now = datetime(2026, 1, 2, 3, 4, 5)
    clock = patch("botocore.auth.datetime") if query else patch("botocore.auth.get_current_datetime")
    with clock as frozen, patch.object(client._endpoint.http_session, "send", transport):
        if query:
            frozen.datetime.utcnow.return_value = now
        else:
            frozen.return_value = now
        client.list_queues()
        client.send_message(QueueUrl=QUEUE, MessageBody="lake + 水",
                            MessageAttributes={"sample": {"DataType": "Binary.raw",
                                                          "BinaryValue": b"\x00\xff"}})
        for current in contract["errors"]:
            try:
                client.get_queue_url(QueueName="missing")
            except ClientError as exc:
                meta = exc.response["ResponseMetadata"]
                assert meta["RequestId"] == "fixture-id" and meta["RetryAttempts"] == 0
                if current == "QueueDoesNotExist":
                    assert isinstance(exc, client.exceptions.QueueDoesNotExist)
                errors[current]["sdkCode"] = exc.response["Error"]["Code"]
            else:
                raise AssertionError(f"{current} did not surface as an SDK error")
    # Each error fixture answers the same signed GetQueueUrl request.
    del requests[3:]
    return result


if __name__ == "__main__":
    print(json.dumps(capture(), indent=2, ensure_ascii=False))
