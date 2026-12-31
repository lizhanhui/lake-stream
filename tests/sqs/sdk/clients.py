"""Run non-Python SDK gates against a queue owned and cleaned up by this process."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import time

from interop import client, endpoints, queue, REGION


HERE = Path(__file__).resolve().parent
PINS = json.loads((HERE.parent / "fixtures/manifest.json").read_text())


def run(kind, no_retry):
    first, second, public = endpoints()
    sqs = client(first, no_retry=no_retry)
    env = {key: value for key, value in os.environ.items()
           if key in ("PATH", "JAVA_HOME", "NODE_PATH", "HOME", "AWS_CA_BUNDLE")}
    env.update(AWS_REGION=REGION, AWS_ACCESS_KEY_ID=os.environ["LAKE_SQS_ACCESS_KEY_ID"],
               AWS_SECRET_ACCESS_KEY=os.environ["LAKE_SQS_SECRET_ACCESS_KEY"],
               AWS_EC2_METADATA_DISABLED="true", AWS_CONFIG_FILE=os.devnull,
               AWS_SHARED_CREDENTIALS_FILE=os.devnull, AWS_PAGER="")
    if token := os.getenv("LAKE_SQS_SESSION_TOKEN"):
        env["AWS_SESSION_TOKEN"] = token
    if no_retry:
        env["AWS_MAX_ATTEMPTS"] = "1"
    if bundle := env.get("AWS_CA_BUNDLE"):
        env["NODE_EXTRA_CA_CERTS"] = bundle
    with queue(sqs, public) as (name, url):
        time.sleep(1)
        if kind == "cli":
            version = subprocess.check_output(["aws", "--version"], env=env, text=True)
            assert version.split()[0] == "aws-cli/" + PINS["awsCli"]
            command = ["aws", "--endpoint-url", second, "--region", REGION, "sqs", "list-queues",
                       "--queue-name-prefix", name, "--output", "json"]
            result = subprocess.check_output(command, env=env, timeout=45)
            assert json.loads(result)["QueueUrls"] == [url]
        elif kind == "js":
            for use_url in ("true", "false"):
                command = ["node", HERE / "smoke.cjs", second, url, name, use_url, PINS["js"]]
                subprocess.run(command, check=True, env=env, timeout=90)
        else:
            command = ["java"]
            if trust := os.getenv("LAKE_SQS_TRUSTSTORE"):
                command.append("-Djavax.net.ssl.trustStore=" + trust)
            command += ["--class-path", os.environ["LAKE_SQS_JAVA_CP"], HERE / "Smoke.java", second, url, name]
            subprocess.run(command, check=True, env=env, timeout=90)
    print(f"{kind}: passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("client", choices=["java", "js", "cli"])
    parser.add_argument("--no-retry", action="store_true")
    args = parser.parse_args()
    run(args.client, args.no_retry)
