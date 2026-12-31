"""Offline tests: Python 3.11+, PyYAML and Helm. No Kubernetes context needed."""

from pathlib import Path
import re
import subprocess
import tomllib
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1]
ROOT = CHART.parents[2]
ENABLED = {"enabled": True, "acknowledgeNoSse": True}


def helm(command, values, success=True):
    args = ["helm", command, str(CHART), "-f", "-"]
    if command == "lint":
        args.append("--strict")
    result = subprocess.run(args, input=yaml.safe_dump(values), capture_output=True, text=True)
    if (result.returncode == 0) != success:
        raise AssertionError(result.stderr + result.stdout)
    return result.stdout


class RenderTest(unittest.TestCase):
    def test_disabled(self):
        helm("lint", {})
        self.assertFalse(helm("template", {}).strip())

    def test_query_is_independently_switchable(self):
        for enabled in (False, True):
            docs = yaml.safe_load_all(helm("template", ENABLED | {"enableQuery": enabled}))
            config = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
            self.assertEqual(tomllib.loads(config["lake-sqs.toml"])["sqs"]["enable_query"], enabled)

    def test_fifo_is_independently_switchable_and_off_by_default(self):
        for overrides in ({}, {"enableFifo": True}, {"enableFifo": True, "enableQuery": True}):
            docs = yaml.safe_load_all(helm("template", ENABLED | overrides))
            data = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
            sqs = tomllib.loads(data["lake-sqs.toml"])["sqs"]
            self.assertEqual(sqs["enable_fifo"], overrides.get("enableFifo", False))
            self.assertEqual(sqs["enable_query"], overrides.get("enableQuery", False))

    def test_dlq_profile_is_independent(self):
        for overrides in ({}, {"enableDlq": True}, {"enableDlq": True, "enableFifo": True}):
            docs = yaml.safe_load_all(helm("template", ENABLED | overrides))
            data = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
            sqs = tomllib.loads(data["lake-sqs.toml"])["sqs"]
            self.assertEqual(sqs["enable_dlq"], overrides.get("enableDlq", False))
            self.assertFalse(sqs["enable_query"])

    def test_queue_limits(self):
        limits = {"maxInFlight": 37, "maxLiveBytes": 17_179_869_185}
        docs = yaml.safe_load_all(helm("template", ENABLED | limits))
        config = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
        sqs = tomllib.loads(config["lake-sqs.toml"])["sqs"]
        self.assertEqual(sqs["max_in_flight"], limits["maxInFlight"])
        self.assertEqual(sqs["max_live_bytes"], limits["maxLiveBytes"])
        for key in limits:
            helm("template", ENABLED | {key: 0}, success=False)

    def test_enabled(self):
        values = ENABLED | {"port": 9443, "origin": "https://sqs.example.test:9443"}
        helm("lint", values)
        manifest = helm("template", values)
        self.assertNotRegex(manifest, re.compile("mysql|oceanbase|3306|kafka|mqtt|brokercontext", re.I))
        objects = list(yaml.safe_load_all(manifest))
        self.assertEqual(len(objects), 4)
        docs = {doc["kind"]: doc["spec"] if "spec" in doc else doc["data"] for doc in objects}
        cfg = tomllib.loads(docs["ConfigMap"]["lake-sqs.toml"])
        self.assertFalse(cfg["provision"])
        self.assertNotIn("host", cfg["partition"])
        self.assertNotIn("local_kv", cfg)
        sqs = cfg["sqs"]
        self.assertEqual(sqs["origin"], values["origin"])
        self.assertEqual(sqs["listen"], "0.0.0.0:9443")
        self.assertFalse(sqs["development_http"])
        self.assertTrue(sqs["acknowledge_no_sse"])
        pod = docs["Deployment"]["template"]
        self.assertEqual(docs["Service"]["selector"], pod["metadata"]["labels"])
        self.assertEqual([p["port"] for p in docs["Service"]["ports"]], [9443])
        (container,) = pod["spec"]["containers"]
        self.assertEqual(container["command"], ["/app/lake-broker"])
        self.assertEqual(container["args"], ["--sqs-only", "--config", "/etc/lake/lake-sqs.toml"])
        for probe, path in [("livenessProbe", "/healthz"), ("readinessProbe", "/readyz")]:
            self.assertEqual(container[probe]["httpGet"], {"path": path, "port": "admin"})
        refs = {e["name"]: e["valueFrom"]["secretKeyRef"] for e in container["env"]}
        self.assertEqual(len(refs), 5)
        key_vars = [sqs["receipt_key_env"], sqs["pagination_key_env"], cfg["partition"]["rpc_key_env"]]
        identity = sqs["identities"][0]
        key_vars.extend([identity["access_key_env"], identity["secret_key_env"]])
        self.assertEqual(set(refs), set(key_vars))
        self.assertEqual(len({refs[key]["name"] for key in key_vars[:3]}), 3)
        self.assertTrue(any("secret" in v for v in pod["spec"]["volumes"]))
        policy = docs["NetworkPolicy"]
        self.assertEqual(policy["podSelector"]["matchLabels"], pod["metadata"]["labels"])
        self.assertEqual({p["port"] for rule in policy["egress"] for p in rule["ports"]},
                         {53, 9800, 9801, 7900, 7921})
        for rule in policy["egress"]:
            self.assertTrue(all(peer["podSelector"]["matchLabels"] for peer in rule["to"]))

    def test_token_and_multiple_principals(self):
        identity = yaml.safe_load((CHART / "values.yaml").read_text())["identities"][0]
        other = identity | {"secret": "alternate", "principal": "other", "sessionToken": True}
        docs = list(yaml.safe_load_all(helm("template", ENABLED | {"identities": [identity, other]})))
        config = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
        identities = tomllib.loads(config["lake-sqs.toml"])["sqs"]["identities"]
        self.assertNotIn("token_env", identities[0])
        deploy = next(d for d in docs if d["kind"] == "Deployment")
        env = deploy["spec"]["template"]["spec"]["containers"][0]["env"]
        token = next(e for e in env if e["name"] == identities[1]["token_env"])
        self.assertEqual(token["valueFrom"]["secretKeyRef"], {"name": "alternate", "key": "token"})

    def test_rotation(self):
        identity = yaml.safe_load((CHART / "values.yaml").read_text())["identities"][0]
        identity.update(notBeforeMs=1770000000000, expiresAtMs=1880000000000)
        values = ENABLED | {"previousReceiptSecret": "receipt-v1", "previousPaginationSecret": "page-v1",
                            "identities": [identity]}
        docs = list(yaml.safe_load_all(helm("template", values)))
        config = next(d["data"] for d in docs if d["kind"] == "ConfigMap")
        sqs = tomllib.loads(config["lake-sqs.toml"])["sqs"]
        self.assertEqual(sqs["identities"][0]["expires_at_ms"], identity["expiresAtMs"])
        self.assertEqual(sqs["identities"][0]["not_before_ms"], identity["notBeforeMs"])
        deploy = next(d for d in docs if d["kind"] == "Deployment")
        env = deploy["spec"]["template"]["spec"]["containers"][0]["env"]
        refs = {item["name"]: item["valueFrom"]["secretKeyRef"]["name"] for item in env}
        self.assertEqual(refs[sqs["previous_receipt_key_envs"][0]], "receipt-v1")
        self.assertEqual(refs[sqs["previous_pagination_key_envs"][0]], "page-v1")

    def test_invalid(self):
        for override in [{"port": 0}, {"port": 9810}, {"acknowledgeNoSse": False},
                         {"origin": "http://sqs.example.test"}, {"tlsSecret": ""},
                         {"identities": []}, {"smHosts": []}, {"pmHosts": []},
                         {"provision": True}, {"receiptSecret": "lake-sqs-pagination"}]:
            with self.subTest(override=override):
                helm("template", ENABLED | override, success=False)

    def test_invalid_lint(self):
        helm("lint", {"enabled": True}, success=False)

    def test_storage_preflight(self):
        from preflight import validate

        sm = {"metadata_backend": "raft", "metadata_retention_secs": 16 * 86400}
        pm = {"metadata_backend": "raft"}
        nodes = [{"node_id": str(i), "journal_path": "/data/ring", "journal_max_batch_bytes": 2097152,
                  "object_store_url": "s3://example"} for i in range(3)]
        host = {"storage_class": "journal_s3", "replication_factor": 3}
        ps = {"partition": {"host": host}}
        validate([sm], [pm], nodes, [ps])
        for unsafe in [([sm | {"metadata_retention_secs": 259200}], [pm], nodes, [ps]),
                       ([sm], [{}], nodes, [ps]), ([sm], [pm], nodes[:2], [ps]),
                       ([sm], [pm], nodes + [nodes[0] | {"node_id": "3", "journal_path": ""}], [ps]),
                       ([sm], [pm], nodes + [nodes[0] | {"node_id": "3", "journal_max_batch_bytes": 1052672}], [ps]),
                       ([sm], [pm], nodes, [{"partition": {"host": host | {"storage_class": "memory"}}}])]:
            with self.subTest(unsafe=unsafe), self.assertRaises(ValueError):
                validate(*unsafe)

    def test_runbook_storage_examples(self):
        from preflight import validate

        snippets = re.findall(r"~~~toml\n(.*?)~~~", (CHART / "README.md").read_text(), re.S)
        sm, en, host = map(tomllib.loads, snippets)
        pm = tomllib.loads((ROOT / "conf/partition-manager.toml").read_text())
        validate([sm], [pm], [en | {"node_id": str(i)} for i in range(3)], [host])
        self.assertEqual(host["cluster_id"], host["partition"]["managers"]["cluster"])
        self.assertNotIn("sqs", host)

    def test_example_and_image(self):
        cfg = tomllib.loads((ROOT / "conf/lake-sqs.toml").read_text())
        self.assertFalse(cfg["provision"])
        self.assertFalse(cfg["sqs"]["acknowledge_no_sse"])
        self.assertNotIn("host", cfg["partition"])
        image = (ROOT / "deploy/Dockerfile").read_text()
        self.assertIn("--bin partition-manager", image)
        self.assertIn("/out/partition-manager", image)


if __name__ == "__main__":
    unittest.main()
