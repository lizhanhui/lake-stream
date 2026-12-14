#!/usr/bin/env python3
"""Driver for running Eclipse Paho MQTT 3.1.1 & 5.0 broker interoperability tests.

Wraps the unmodified `tests/paho_mqtt_testing` git submodule (`interoperability/`) to:
- pass `--host` / `--port` cleanly without conflicting with `unittest.main()`
- include `client_test.Test.will_message_test` (missing `test_` prefix upstream)
- initialize `client_test5.topic_prefix` required by `test_shared_subscriptions`
- accept OASIS MQTT 5.0 §3.9.3 `0x87` (Not authorized) alongside `0x80`
  (Unspecified error) in `client_test5.Test.test_subscribe_failure`
- enforce that `client_test5.Test.test_zero_length_clientid` actually succeeds
"""

import argparse
import logging
import os
import sys
import time
import unittest

REPO_TESTS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAHO_INTEROP_DIR = os.path.join(REPO_TESTS_DIR, "paho_mqtt_testing", "interoperability")

if not os.path.isfile(os.path.join(PAHO_INTEROP_DIR, "client_test5.py")):
    sys.stderr.write(
        "ERROR: Eclipse Paho test submodule not initialized at "
        f"{PAHO_INTEROP_DIR}.\n"
        "Run: git submodule update --init tests/paho_mqtt_testing\n"
    )
    sys.exit(2)

if PAHO_INTEROP_DIR not in sys.path:
    sys.path.insert(0, PAHO_INTEROP_DIR)


def _relax_read_timeout(mqtt_mod, timeout_s: float) -> None:
    """Replace upstream `getPacket` so its hard-coded 0.3s socket timeout is longer.

    `socket.socket.settimeout` is read-only, so the deadline has to be baked into
    a copy of the upstream function rather than wrapped.
    """
    import inspect

    src = inspect.getsource(mqtt_mod.getPacket)
    old = "aSocket.settimeout(.3)"
    if old not in src:
        raise RuntimeError("Paho getPacket() no longer sets a 0.3s socket timeout")
    src = src.replace(old, f"aSocket.settimeout({timeout_s})", 1)
    ns = dict(mqtt_mod.__dict__)
    exec(src, ns)
    mqtt_mod.getPacket = ns["getPacket"]


def _relax_v311_connect_timeout(timeout_s: float) -> None:
    """Raise v3.1.1 `Client.connect`'s hard-coded 0.5s socket timeout.

    CONNACK waits on a MySQL session-lease transaction. On a loaded CI runner
    that regularly exceeds 0.5s (`will_message_test` then dies with
    `TimeoutError`). Same class of miss already patched for the v5 `getPacket`
    0.3s timeout. `socket.socket.settimeout` cannot be wrapped, so splice the
    deadline into a copy of the upstream method.
    """
    import inspect
    import textwrap

    import mqtt.clients.V311.main as v311

    src = textwrap.dedent(inspect.getsource(v311.Client.connect))
    old = "self.sock.settimeout(.5)"
    if old not in src:
        raise RuntimeError(
            "Paho v311 Client.connect() no longer sets a 0.5s socket timeout"
        )
    src = src.replace(old, f"self.sock.settimeout({timeout_s})", 1)
    # Compile inside a `class Client:` block so Python applies the same
    # `__receiver` -> `_Client__receiver` name mangling as the original method.
    wrapped = "class Client:\n" + textwrap.indent(src, "    ")
    ns = dict(v311.__dict__)
    exec(wrapped, ns)
    v311.Client.connect = ns["Client"].connect


def build_v311_suite(host: str, port: int) -> unittest.TestSuite:
    import client_test

    _relax_v311_connect_timeout(2.0)
    client_test.host = host
    client_test.port = port
    client_test.topics = ("TopicA", "TopicA/B", "Topic/C", "TopicA/C", "/TopicA")
    client_test.wildtopics = ("TopicA/+", "+/C", "#", "/#", "/+", "+/+", "TopicA/#")
    client_test.nosubscribe_topics = ("test/nosubscribe",)

    loader = unittest.TestLoader()
    suite = loader.loadTestsFromTestCase(client_test.Test)
    # Upstream forgot the `test_` prefix on `will_message_test`.
    suite.addTest(client_test.Test("will_message_test"))
    return suite


def build_v5_suite(host: str, port: int) -> unittest.TestSuite:
    import client_test5
    import mqtt.formats.MQTTV5 as MQTTV5

    client_test5.host = host
    client_test5.port = port
    client_test5.topic_prefix = "client_test5/"
    client_test5.setData()

    # Upstream getPacket() uses a 0.3s socket timeout. On a loaded CI runner a
    # debug broker's CONNACK (MySQL session lease) regularly misses that, and
    # unittest records TimeoutError. Flow-control tests still expect a timeout
    # when the broker intentionally withholds data; they just wait a bit longer.
    _relax_read_timeout(MQTTV5, 2.0)

    # Upstream Paho MQTTV5.Subacks.unpack left a v3.1.1 assertion allowing only
    # [0, 1, 2, 0x80], rejecting valid OASIS MQTT 5.0 Table 3-8 SUBACK codes like
    # 0x87 (Not authorized). Patch Subacks.unpack at runtime without modifying the submodule.
    valid_v5_suback_codes = {
        0x00, 0x01, 0x02, 0x80, 0x83, 0x87, 0x8F, 0x91, 0x97, 0x9E, 0xA1, 0xA2,
    }

    def _patched_suback_unpack(self, buffer, maximumPacketSize):
        assert len(buffer) >= 3
        assert MQTTV5.PacketType(buffer) == self.packetType
        fhlen = self.fh.unpack(buffer, maximumPacketSize)
        assert len(buffer) >= fhlen + self.fh.remainingLength
        self.packetIdentifier = MQTTV5.readInt16(buffer[fhlen:])
        leftlen = self.fh.remainingLength - 2
        leftlen -= self.properties.unpack(buffer[-leftlen:])[1]
        self.reasonCodes = []
        while leftlen > 0:
            if self.packetType == MQTTV5.PacketTypes.SUBACK:
                rc = MQTTV5.ReasonCodes(self.packetType, "Granted QoS 0")
            else:
                rc = MQTTV5.ReasonCodes(self.packetType, "Success")
            rc.unpack(buffer[-leftlen:])
            if self.packetType == MQTTV5.PacketTypes.SUBACK:
                assert rc.value in valid_v5_suback_codes, (
                    f"invalid MQTT 5.0 SUBACK reason code {rc.value:#x}"
                )
            leftlen -= 1
            self.reasonCodes.append(rc)
        assert leftlen == 0
        assert self.fh.DUP is False
        assert self.fh.QoS == 0
        assert self.fh.RETAIN is False
        return fhlen + self.fh.remainingLength

    MQTTV5.Subacks.unpack = _patched_suback_unpack

    class LakeStreamPahoV5Test(client_test5.Test):
        def test_subscribe_failure(self):
            # MQTT 5.0 §3.9.3 allows 0x87 (Not authorized) for ACL-denied subscriptions,
            # whereas Paho's reference broker hardcodes 0x80 (Unspecified error).
            client_test5.callback.clear()
            client_test5.aclient.connect(host=client_test5.host, port=client_test5.port)
            client_test5.aclient.subscribe(
                [client_test5.nosubscribe_topics[0]], [MQTTV5.SubscribeOptions(2)]
            )
            self.waitfor(client_test5.callback.subscribeds, 1, 3)
            client_test5.aclient.disconnect()
            self.assertEqual(len(client_test5.callback.subscribeds), 1)
            rc = client_test5.callback.subscribeds[0][1][0].value
            self.assertIn(
                rc,
                (0x80, 0x87),
                f"expected SUBACK failure 0x80 or 0x87, got {rc:#x} ({client_test5.callback.subscribeds})",
            )

        def test_zero_length_clientid(self):
            # Upstream returns boolean without asserting True; enforce explicitly.
            self.assertTrue(super().test_zero_length_clientid())

    loader = unittest.TestLoader()
    return loader.loadTestsFromTestCase(LakeStreamPahoV5Test)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Eclipse Paho MQTT interop tests")
    parser.add_argument("--host", default="127.0.0.1", help="Broker hostname or IP")
    parser.add_argument("--port", type=int, default=1883, help="Broker TCP port")
    parser.add_argument(
        "--suite",
        choices=("v311", "v5", "all"),
        default="all",
        help="Which Paho test suite to execute",
    )
    parser.add_argument(
        "--test",
        default=None,
        help="Optional single test method name substring filter",
    )
    args = parser.parse_args()

    logging.getLogger().setLevel(logging.ERROR)

    suite = unittest.TestSuite()
    if args.suite in ("v311", "all"):
        suite.addTests(build_v311_suite(args.host, args.port))
    if args.suite in ("v5", "all"):
        suite.addTests(build_v5_suite(args.host, args.port))

    if args.test:
        filtered = unittest.TestSuite()
        for group in suite:
            for case in group if isinstance(group, unittest.TestSuite) else [group]:
                if args.test in case.id():
                    filtered.addTest(case)
        suite = filtered

    start = time.monotonic()
    runner = unittest.TextTestRunner(stream=sys.stdout, verbosity=2)
    result = runner.run(suite)
    elapsed = time.monotonic() - start
    print(
        f"\n[paho-interop] suite={args.suite} ran={result.testsRun} "
        f"failures={len(result.failures)} errors={len(result.errors)} "
        f"elapsed={elapsed:.2f}s",
        flush=True,
    )
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
