"""Offline tests: Python 3.11+, PyYAML and Helm. No Kubernetes context needed."""

from pathlib import Path
import re
import subprocess
import tomllib
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1]
ROOT = CHART.parents[2]
SQS = {"enabled": True, "acknowledgeNoSse": True}
IDENTITY = {"account": "123456789012", "principal": "canary", "secret": "canary",
            "queuePrefix": "test-", "actions": ["SendMessage"]}


def helm(command, broker, success=True, extra_args=()):
    args = ["helm", command, str(CHART), "-f", "-", *extra_args]
    if command == "lint":
        args.append("--strict")
    values = {"mysql": {"host": "mysql", "existingSecret": "db"},
              "broker": {"enabled": True} | broker}
    result = subprocess.run(args, input=yaml.safe_dump(values), capture_output=True, text=True)
    if (result.returncode == 0) != success:
        raise AssertionError(result.stderr or result.stdout[:500])
    return result.stdout


def render(**broker):
    docs = list(yaml.safe_load_all(helm("template", broker)))
    (deploy,) = [doc for doc in docs if doc["kind"] == "Deployment"
                 and doc["metadata"]["name"] != "release-name-stream-manager"]
    name = deploy["metadata"]["name"]
    pod = deploy["spec"]["template"]
    (container,) = pod["spec"]["containers"]
    services = [d["spec"] for d in docs if d["kind"] == "Service" and d["metadata"]["name"] == name]
    service, = services or [None]
    policy, = [d["spec"] for d in docs if d["kind"] == "NetworkPolicy" and d["metadata"]["name"] == name]
    entrypoint, = [d["data"]["entrypoint.sh"] for d in docs if d["kind"] == "ConfigMap"
                   and d["metadata"]["name"] == name + "-entrypoint"]
    # Execute only the config generation in a subshell, redirecting its output to stdout.
    generation, launch = entrypoint.split("} > /tmp/broker.toml")
    if launch.strip() != "exec /app/broker --config /tmp/broker.toml":
        raise AssertionError(launch)
    result = subprocess.run(["bash", "-c", generation + "}"], check=True, text=True,
                            env={"POD_IP": "10.0.0.1", "MYSQL_PASSWORD": 'a"b'}, capture_output=True)
    return tomllib.loads(result.stdout), pod, container, service, policy


class RenderTest(unittest.TestCase):
    def test_disabled(self):
        helm("lint", {"enabled": False})
        disabled = helm("template", {"enabled": False})
        self.assertNotIn("app.kubernetes.io/component: broker", disabled)
        self.assertNotIn("/app/broker", disabled)
        cfg, pod, container, service, policy = render()
        self.assertEqual(cfg["mqtt_port"], 0)
        self.assertEqual(cfg["stream_manager_addrs"], ["release-name-stream-manager:9800"])
        self.assertNotIn("sqs", cfg)
        self.assertEqual(cfg["partition"]["port"], 7921)
        self.assertEqual([p["name"] for p in service["ports"]], ["kafka"])
        self.assertNotIn("LAKE_SQS", str(container["env"]))
        self.assertIn("LAKE_PS_RPC_KEY", str(container["env"]))
        self.assertNotIn("secret", str(pod["spec"]["volumes"]))
        self.assertNotIn("lake-sqs", str(policy))

    def test_partition_independent_of_listeners(self):
        for kafka, mqtt, sqs in [(0, 0, False), (9092, 0, False), (0, 1883, False),
                                 (0, 0, True), (9092, 1883, True)]:
            with self.subTest(kafka=kafka, mqtt=mqtt, sqs=sqs):
                values = {"kafkaPort": kafka, "mqttPort": mqtt, "sqs": SQS if sqs else {},
                          "partition": {"port": 7950, "rpcSecret": "peer-key"}}
                helm("lint", values)
                cfg, _, container, service, policy = render(**values)
                self.assertEqual(cfg["advertise_host"], "10.0.0.1")
                self.assertEqual(cfg["partition"], {"manager_addrs": ["lake-pm:7900"],
                                                "lifecycle_manager_addrs": ["lake-pm:7901"],
                                                "port": 7950,
                                                    "rpc_key_env": "LAKE_PS_RPC_KEY", "timeout_ms": 5000})
                self.assertEqual(cfg["kafka_port"], kafka)
                self.assertEqual("advertise_vip" in cfg, bool(kafka))
                self.assertEqual("advertise_vip_port" in cfg, bool(kafka))
                rpc, = [e for e in container["env"] if e["name"] == cfg["partition"]["rpc_key_env"]]
                self.assertEqual(rpc["valueFrom"]["secretKeyRef"], {"name": "peer-key", "key": "key"})
                ports = {kafka, mqtt, 9324 if sqs else 0} - {0}
                self.assertEqual(service is not None, bool(ports))
                if service:
                    self.assertEqual({p["port"] for p in service["ports"]}, ports)
                self.assertEqual({p["containerPort"] for p in container["ports"]}, ports | {7950, 9093, 9812})
                for direction, key in [("ingress", "from"), ("egress", "to")]:
                    rules = {p["port"]: rule.get(key) for rule in policy[direction] for p in rule["ports"]}
                    self.assertNotIn(0, rules)
                    self.assertEqual(9092 in rules, bool(kafka))
                    self.assertEqual(rules[7950], [{"podSelector": policy["podSelector"]}])
                self.assertEqual(rules[7900], [{"podSelector": {"matchLabels": {"lake-storage": "pm"}}}])

    def test_mqtt_without_sqs(self):
        cfg, _, container, service, policy = render(mqttPort=1883)
        self.assertEqual(cfg["mqtt_port"], 1883)
        self.assertNotIn("sqs", cfg)
        self.assertNotIn("host", cfg["partition"])
        self.assertIn(cfg["partition"]["rpc_key_env"], {e["name"] for e in container["env"]})
        self.assertNotIn("LAKE_SQS", str(container))
        self.assertEqual({p["port"] for p in service["ports"]}, {9092, 1883})
        self.assertIn(7921, {p["port"] for r in policy["egress"] for p in r["ports"]})

    def test_sqs_profiles_and_limits(self):
        for overrides in ({}, {"enableQuery": True}, {"enableFifo": True}, {"enableDlq": True},
                          {"enableQuery": True, "enableFifo": True, "enableDlq": True}):
            limits = {"maxInFlight": 37, "maxLiveBytes": 17_179_869_185}
            cfg, _, _, service, _ = render(sqs=SQS | overrides | limits)
            self.assertEqual(cfg["mqtt_port"], 0)
            self.assertEqual({p["port"] for p in service["ports"]}, {9092, 9324})
            sqs = cfg["sqs"]
            self.assertEqual(sqs["enable_query"], overrides.get("enableQuery", False))
            self.assertEqual(sqs["enable_fifo"], overrides.get("enableFifo", False))
            self.assertEqual(sqs["enable_dlq"], overrides.get("enableDlq", False))
            self.assertEqual(sqs["max_in_flight"], limits["maxInFlight"])
            self.assertEqual(sqs["max_live_bytes"], limits["maxLiveBytes"])

    def test_shared_broker(self):
        values = {"sqs": SQS | {"port": 9443, "origin": "https://sqs.example.test:9443"},
                  "mqttPort": 1883, "clusterId": "test", "smHosts": ["sm1", "sm2"],
                  "partition": {"pmHosts": ["pm1", "pm2"], "rpcSecret": "shared-rpc",
                                "storageSecret": "ps-object-store"}}
        helm("lint", values)
        cfg, pod, container, service, policy = render(**values)
        self.assertEqual(cfg["cluster_id"], "test")
        self.assertEqual(cfg["stream_manager_addrs"], ["sm1:9800", "sm2:9800"])
        self.assertNotIn("mysql_host", cfg)
        self.assertNotIn("mysql_password", cfg)
        self.assertNotIn("broker_ttl_ms", cfg)
        self.assertEqual(cfg["advertise_host"], "10.0.0.1")
        self.assertEqual(cfg["partition"]["manager_addrs"], ["pm1:7900", "pm2:7900"])
        self.assertEqual(container["envFrom"], [{"secretRef": {"name": "ps-object-store"}}])
        self.assertNotIn("host", cfg["partition"])
        self.assertNotIn("provision", cfg)
        sqs = cfg["sqs"]
        self.assertFalse(sqs["provision"])
        self.assertGreater(sqs["table"], 1)
        self.assertEqual(sqs["origin"], values["sqs"]["origin"])
        self.assertEqual(sqs["listen"], "0.0.0.0:9443")
        self.assertFalse(sqs["development_http"])
        self.assertTrue(sqs["acknowledge_no_sse"])
        self.assertEqual(container["name"], "broker")
        ports = {p["name"]: p["containerPort"] for p in container["ports"]}
        self.assertEqual({p["targetPort"]: p["port"] for p in service["ports"]},
                         {"kafka": 9092, "mqtt": 1883, "sqs": 9443})
        self.assertEqual(ports["sqs"], 9443)
        for key in ("health", "kafka", "mqtt", "mesh"):
            self.assertEqual(ports[key], cfg[key + "_port"])
        for probe, path in [("livenessProbe", "/healthz"), ("readinessProbe", "/readyz")]:
            self.assertEqual(container[probe]["httpGet"], {"path": path, "port": "health"})
        refs = {e["name"]: e["valueFrom"]["secretKeyRef"] for e in container["env"] if "secretKeyRef" in e["valueFrom"]}
        self.assertEqual(refs[cfg["partition"]["rpc_key_env"]]["name"], "shared-rpc")
        self.assertNotIn("MYSQL_PASSWORD", refs)
        self.assertNotEqual(refs[sqs["receipt_key_env"]]["name"], refs[sqs["pagination_key_env"]]["name"])
        identity = sqs["identities"][0]
        self.assertEqual(refs[identity["access_key_env"]]["key"], "access")
        self.assertEqual(refs[identity["secret_key_env"]]["key"], "secret")
        (tls,) = [v for v in pod["spec"]["volumes"] if "secret" in v]
        self.assertEqual(tls["secret"]["secretName"], "lake-sqs-tls")
        mount, = [m for m in container["volumeMounts"] if m["name"] == tls["name"]]
        self.assertTrue(mount["readOnly"])
        self.assertEqual(sqs["tls_key"], mount["mountPath"] + "/tls.key")
        self.assertEqual(sqs["tls_cert"], mount["mountPath"] + "/tls.crt")
        self.assertEqual(policy["podSelector"]["matchLabels"], service["selector"])
        self.assertLessEqual(service["selector"].items(), pod["metadata"]["labels"].items())
        ingress = {p["port"]: r["from"] for r in policy["ingress"] for p in r["ports"]}
        self.assertEqual(ingress[9443], [{"podSelector": {"matchLabels": {"lake-sqs-client": "release-name"}}}])
        self.assertIn("lake-sqs-monitor", str(ingress[9812]))
        self.assertIn(1883, ingress)
        self.assertIn(ports["mesh"], ingress)
        egress = {p["port"]: r.get("to") for r in policy["egress"] for p in r["ports"]}
        for port in (53, 9800, 9801, 9092, ports["mesh"]):
            self.assertIn(port, egress)
        self.assertNotIn(3306, egress)
        for port in (7900, 7901, 7921):
            self.assertTrue(egress[port][0]["podSelector"]["matchLabels"])

    def test_custom_external_pm_ports(self):
        cfg, _, _, _, policy = render(
            partition={"pmHosts": ["pm1", "pm2"], "pmPort": 17900, "pmLifecyclePort": 17901}
        )
        self.assertEqual(cfg["partition"]["manager_addrs"], ["pm1:17900", "pm2:17900"])
        self.assertEqual(
            cfg["partition"]["lifecycle_manager_addrs"], ["pm1:17901", "pm2:17901"]
        )
        egress = {p["port"]: r.get("to") for r in policy["egress"] for p in r["ports"]}
        for port in (17900, 17901):
            self.assertTrue(egress[port][0]["podSelector"]["matchLabels"])
        self.assertNotIn(7900, egress)
        self.assertNotIn(7901, egress)

    def test_rotation_and_multiple_principals(self):
        other = IDENTITY | {"secret": "alternate", "principal": "other", "sessionToken": True,
                            "notBeforeMs": 1770000000000, "expiresAtMs": 1880000000000}
        values = SQS | {"previousReceiptSecret": "receipt-v1", "previousPaginationSecret": "page-v1",
                        "identities": [IDENTITY, other]}
        cfg, _, container, _, _ = render(sqs=values)
        sqs = cfg["sqs"]
        self.assertNotIn("token_env", sqs["identities"][0])
        second = sqs["identities"][1]
        self.assertEqual(second["expires_at_ms"], other["expiresAtMs"])
        self.assertEqual(second["not_before_ms"], other["notBeforeMs"])
        refs = {e["name"]: e["valueFrom"]["secretKeyRef"] for e in container["env"] if "secretKeyRef" in e["valueFrom"]}
        self.assertEqual(refs[second["token_env"]], {"name": "alternate", "key": "token"})
        self.assertEqual(refs[sqs["previous_receipt_key_envs"][0]]["name"], "receipt-v1")
        self.assertEqual(refs[sqs["previous_pagination_key_envs"][0]]["name"], "page-v1")

    def test_invalid_partition(self):
        for override in [{"port": 0}, {"port": 9812}, {"port": 9092}, {"port": 9093}, {"pmHosts": []},
                         {"pmPort": 7901, "pmLifecyclePort": 7901}, {"pmLifecyclePort": 0},
                         {"rpcSecret": ""}, {"rpcSecret": "db"}, {"storageSecret": "lake-ps-rpc"},
                         {"managers": {}}, {"host": {}}]:
            with self.subTest(override=override):
                helm("template", {"partition": override}, success=False)
        helm("template", {"mqttPort": 7921}, success=False)
        helm("template", {"sqs": SQS | {"port": 7921}}, success=False)

    def test_invalid(self):
        for override in [{"port": 0}, {"port": 9812}, {"port": 9092}, {"acknowledgeNoSse": False},
                         {"origin": "http://sqs.example.test"}, {"tlsSecret": ""}, {"identities": []},
                         {"table": 1}, {"maxInFlight": 0}, {"maxLiveBytes": 0}, {"provision": True},
                         {"enableFifo": None}, {"maxLiveBytes": None},
                         {"receiptSecret": "lake-sqs-pagination"}, {"paginationSecret": "db"}]:
            with self.subTest(override=override):
                helm("template", {"sqs": SQS | override}, success=False)
        for override in [{"enabled": False}, {"healthPort": 0}, {"mqttPort": 9324}, {"mqttPort": 9092},
                         {"partition": {"pmHosts": []}}, {"partition": {"host": {"id": 1}}}]:
            with self.subTest(override=override):
                helm("template", {"sqs": SQS} | override, success=False)
        helm("lint", {"sqs": {"enabled": True}}, success=False)
        helm("template", {"sqs": SQS}, success=False, extra_args=["--set", "broker.sqs.port=9092"])

    def test_runbook_release(self):
        guide = (CHART / "SQS.md").read_text()
        site, = re.findall(r"~~~yaml\n(.*?)~~~", guide, re.S)
        result = subprocess.run(["helm", "template", "canary", str(CHART), "-f", "-"],
                                input=site, check=True, capture_output=True, text=True)
        docs = list(yaml.safe_load_all(result.stdout))
        running = [d["metadata"]["name"] for d in docs if d["kind"] in ("Deployment", "StatefulSet")
                   and d["spec"]["replicas"] > 0]
        self.assertEqual(running, ["canary-broker"])
        self.assertIn("/readyz/sqs", guide)
        self.assertIn("--bin partition-manager", (ROOT / "deploy/Dockerfile").read_text())

    def test_storage_preflight(self):
        from preflight import validate

        sm = {"metadata_backend": "raft", "metadata_retention_secs": 16 * 86400}
        pm = {"metadata_backend": "raft", "cluster": "test"}
        nodes = [{"node_id": str(i), "journal_path": "/data/ring", "journal_max_batch_bytes": 2097152,
                  "object_store_url": "s3://example"} for i in range(3)]
        host = {"port": 7921, "manager_addrs": ["pm:7900"], "rpc_key_env": "LAKE_PS_RPC_KEY"}
        ps = {"advertise_host": "broker-1", "cluster_id": "test", "partition": host}
        validate([sm], [pm], nodes, [ps, ps | {"advertise_host": "broker-2"}])
        for change in ({"server": {}}, {"partitions": []}, {"mode": "create"},
                       {"host": {}}, {"managers": {}}, {"port": 0}, {"rpc_key_env": ""}, {"manager_addrs": []},
                       {"listen": "0.0.0.0:0"}, {"storage_class": "memory"}, {"replication_factor": 2}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate([sm], [pm], nodes, [ps | {"partition": host | change}])
        for unsafe in [([sm], [pm], nodes, [ps, ps]),
                       ([sm], [pm], nodes, [ps | {"cluster_id": "different"}]),
                       ([sm | {"metadata_retention_secs": 259200}], [pm], nodes, [ps]),
                       ([sm], [{}], nodes, [ps]), ([sm], [pm], nodes[:2], [ps]),
                       ([sm], [pm], nodes + [nodes[0] | {"node_id": "3", "journal_path": ""}], [ps]),
                       ([sm], [pm], nodes + [nodes[0] | {"node_id": "3", "journal_max_batch_bytes": 1052672}], [ps]),
                       ([sm], [pm], nodes, [ps | {"advertise_host": ""}])]:
            with self.subTest(unsafe=unsafe), self.assertRaises(ValueError):
                validate(*unsafe)

    def test_runbook_storage_examples(self):
        from preflight import validate

        snippets = re.findall(r"~~~toml\n(.*?)~~~", (CHART / "SQS.md").read_text(), re.S)
        sm, en, layout, host = map(tomllib.loads, snippets)
        pm = tomllib.loads((ROOT / "conf/partition-manager.toml").read_text()) | layout
        table, = pm["tables"]
        self.assertEqual(table["id"], 20)
        self.assertEqual(table["ranges"], [{"id": 2}])
        ps = host["partition"]
        self.assertTrue({"server", "partitions", "mode"}.isdisjoint(ps))
        for key in ("storage_class", "replication_factor"):
            self.assertEqual(table[key], ps[key])
        validate([sm], [pm], [en | {"node_id": str(i)} for i in range(3)], [host])
        self.assertEqual(host["cluster_id"], pm["cluster"])
        self.assertEqual(ps["manager_addrs"], ["10.1.0.20:7900"])
        self.assertIn("stream_manager_addrs", host)
        self.assertNotIn("mysql_host", host)


if __name__ == "__main__":
    unittest.main()