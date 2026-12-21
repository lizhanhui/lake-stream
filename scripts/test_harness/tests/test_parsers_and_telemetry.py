"""Tests for suite output parsers and Prometheus /metrics parser."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from test_harness.suites.base import CaseStatus, parse_duration_to_ms
from test_harness.suites.chaos import chaos_case_ok, parse_chaos_output
from test_harness.suites.density import parse_density_output
from test_harness.suites.profiling import (
    kafka_case_ok,
    parse_criterion_output,
    parse_kafka_output,
    parse_pipeline_output,
)
from test_harness.suites.sla import (
    journal_rpo_case_ok,
    journal_rpo_output_has_result,
    journal_rpo_verify_timeout_secs,
    parse_failover_output,
)
from test_harness.telemetry import parse_prometheus_text, sum_metric


class ParserAndTelemetryTests(unittest.TestCase):
    def test_parse_duration_to_ms(self) -> None:
        self.assertAlmostEqual(parse_duration_to_ms("500ns") or 0.0, 0.0005, places=6)
        self.assertAlmostEqual(parse_duration_to_ms("462us") or 0.0, 0.462, places=4)
        self.assertAlmostEqual(parse_duration_to_ms("1.50 µs") or 0.0, 0.0015, places=5)
        self.assertAlmostEqual(parse_duration_to_ms("19.8ms") or 0.0, 19.8, places=4)
        self.assertAlmostEqual(parse_duration_to_ms("2.50s") or 0.0, 2500.0, places=4)
        self.assertIsNone(parse_duration_to_ms("-"))

    def test_parse_failover_active_and_idle(self) -> None:
        active_out = """
PHASE_MARKERS outage_start=Some(1700000001000) restart_start=Some(1700000007000) stop=Some(1700000011000) victim=Some("9.134.135.80:9801")
STREAM_RESULT sid=1 name=sla-s0 role=PRIMARY init_pri=9.134.135.80:9801 final_pri=9.134.132.135:9801 epoch=1->2->2 base_p50_ms=0.32 base_p99_ms=0.55 base_max_gap_ms=4 outage_write_rto_ms=26 outage_write_errs=0 outage_ep_bumps=1 outage_read_rto_ms=19 outage_read_errs=0 restart_write_gap_ms=4 restart_write_errs=0 restart_ep_bumps=0 restart_read_gap_ms=18 restart_read_errs=0 acked=4200 live_read_recs=9000 live_corrupt=0
STREAM_RESULT sid=2 name=sla-s1 role=SECONDARY init_pri=9.134.132.135:9801 final_pri=9.134.132.135:9801 epoch=1->2->2 base_p50_ms=0.30 base_p99_ms=0.49 base_max_gap_ms=4 outage_write_rto_ms=34 outage_write_errs=0 outage_ep_bumps=1 outage_read_rto_ms=20 outage_read_errs=0 restart_write_gap_ms=5 restart_write_errs=0 restart_ep_bumps=0 restart_read_gap_ms=19 restart_read_errs=0 acked=4180 live_read_recs=8900 live_corrupt=0
STREAM_RESULT sid=3 name=sla-s2 role=UNAFFECTED init_pri=21.6.29.178:9801 final_pri=21.6.29.178:9801 epoch=1->1->1 base_p50_ms=0.29 base_p99_ms=0.45 base_max_gap_ms=4 outage_write_rto_ms=5 outage_write_errs=0 outage_ep_bumps=0 outage_read_rto_ms=19 outage_read_errs=0 restart_write_gap_ms=4 restart_write_errs=0 restart_ep_bumps=0 restart_read_gap_ms=18 restart_read_errs=0 acked=4250 live_read_recs=9100 live_corrupt=0
VERIFY_SUMMARY verified_acked=12630 verified_unacked=2 missing_acked=0 corrupted=0 gaps=0 sealed=6 flushed=6
FAILOVER_BENCH_RESULT: PASS
"""
        parsed = parse_failover_output(active_out)
        self.assertTrue(parsed["bench_pass"])
        self.assertEqual(parsed["metrics"]["primary_write_rto_ms"], 26.0)
        self.assertEqual(parsed["metrics"]["secondary_write_rto_ms"], 34.0)
        self.assertEqual(parsed["metrics"]["unaffected_write_rto_ms"], 5.0)
        self.assertEqual(parsed["metrics"]["outage_write_rto_ms"], 34.0)
        self.assertEqual(parsed["metrics"]["outage_read_rto_ms"], 20.0)
        self.assertEqual(parsed["metrics"]["base_p99_ms"], 0.55)
        self.assertEqual(parsed["invariants"]["missing_acked"], 0)
        self.assertEqual(parsed["invariants"]["outage_write_errs"], 0)

        idle_out = """
IDLE_RESULT sid=1 name=idle-s0 role=PRIMARY init_pri=9.134.135.80:9801 final_pri=9.134.132.135:9801 epoch=1->2 proactive_failover_ms=1298 post_write_ms=1
IDLE_RESULT sid=2 name=idle-s1 role=SECONDARY init_pri=9.134.132.135:9801 final_pri=9.134.132.135:9801 epoch=1->2 proactive_failover_ms=236 post_write_ms=1
VERIFY_SUMMARY verified_acked=130 verified_unacked=0 missing_acked=0 corrupted=0 gaps=0 sealed=2 flushed=2
FAILOVER_BENCH_RESULT: PASS
"""
        idle = parse_failover_output(idle_out)
        self.assertTrue(idle["bench_pass"])
        self.assertEqual(idle["metrics"]["primary_proactive_failover_ms"], 1298.0)
        self.assertEqual(idle["metrics"]["secondary_proactive_failover_ms"], 236.0)

    def test_parse_journal_rpo_summary(self) -> None:
        sample = """
JOURNAL_RPO storage_class=journal_s3 rf=2 streams=3 pre_kill_acked=384 post_recovery_appends=15
VERIFY_SUMMARY verified_acked=399 verified_unacked=0 missing_acked=0 corrupted=0 gaps=0 sealed=3 flushed=3
FAILOVER_BENCH_RESULT: PASS
"""
        parsed = parse_failover_output(sample)
        self.assertTrue(parsed["bench_pass"])
        self.assertEqual(parsed["journal_rpo"]["storage_class"], "journal_s3")
        self.assertEqual(parsed["journal_rpo"]["rf"], 2)
        self.assertEqual(parsed["metrics"]["pre_kill_acked"], 384.0)
        self.assertEqual(parsed["metrics"]["post_recovery_appends"], 15.0)
        self.assertEqual(parsed["invariants"]["pre_kill_acked"], 384)
        self.assertEqual(parsed["invariants"]["missing_acked"], 0)
        self.assertEqual(parsed["invariants"]["flushed"], 3)

        self.assertTrue(journal_rpo_case_ok(parsed, rf=2))
        self.assertFalse(journal_rpo_case_ok(parsed, rf=3))

    def test_journal_rpo_rejects_incomplete_or_mismatched_pass(self) -> None:
        sample = (
            "JOURNAL_RPO storage_class=journal_s3 rf=3 streams=3 pre_kill_acked=384 "
            "post_recovery_appends=15\n"
            "VERIFY_SUMMARY verified_acked=399 verified_unacked=0 missing_acked=0 "
            "corrupted=0 gaps=0 sealed=3 flushed=3\nFAILOVER_BENCH_RESULT: PASS\n"
        )
        self.assertTrue(journal_rpo_case_ok(parse_failover_output(sample), rf=3))
        for field, invalid in [
            ("journal_s3", "s3"), ("streams=3", "streams=2"),
            ("pre_kill_acked=384", "pre_kill_acked=1"),
            ("post_recovery_appends=15", "post_recovery_appends=14"),
            ("verified_acked=399", "verified_acked=398"),
            ("missing_acked=0", ""), ("corrupted=0", "corrupted=1"),
            ("gaps=0", ""), ("flushed=3", "flushed=2"), ("sealed=3", "sealed=2"),
            ("VERIFY_SUMMARY", "VERIFY_SUMMARY gaps=1\nVERIFY_SUMMARY"),
            ("PASS", "PASS\nFAILOVER_BENCH_RESULT: FAIL"),
        ]:
            with self.subTest(field=field):
                parsed = parse_failover_output(sample.replace(field, invalid))
                self.assertFalse(journal_rpo_case_ok(parsed, rf=3))

    def test_journal_rpo_wait_covers_seal_and_flush_deadlines(self) -> None:
        wait = journal_rpo_verify_timeout_secs()
        # 3 streams can each spend a full seal deadline and still succeed, then
        # each spend a full flush deadline before the bench prints FAIL.
        self.assertGreater(wait, 3 * (45 + 60))

    def test_completed_flush_failure_is_fail_not_an_empty_error(self) -> None:
        text = """
FAIL stream=1 recovered extent did not flush with end_offset>=128
JOURNAL_RPO storage_class=journal_s3 rf=1 streams=3 pre_kill_acked=384 post_recovery_appends=12
VERIFY_SUMMARY verified_acked=384 verified_unacked=0 missing_acked=0 corrupted=0 gaps=0 sealed=3 flushed=0
FAILOVER_BENCH_RESULT: FAIL
"""
        self.assertTrue(journal_rpo_output_has_result(text))
        parsed = parse_failover_output(text)
        self.assertFalse(parsed["bench_pass"])
        self.assertEqual(parsed["metrics"]["post_recovery_appends"], 12.0)
        self.assertEqual(parsed["invariants"]["pre_kill_acked"], 384)
        self.assertFalse(journal_rpo_case_ok(parsed, rf=1))
        status = CaseStatus.PASS if journal_rpo_case_ok(parsed, rf=1) else CaseStatus.FAIL
        self.assertEqual(status, CaseStatus.FAIL)

    def test_parse_chaos_output(self) -> None:
        sample = """
CHAOS_START stream=chaos-k1 stream_id=1 rf=3 epoch=1 primary=9.134.132.135:9801 senders=2 pipeline=8 payload=1024B duration=32s
LIVE_READ_DONE ok_reads=21077 ok_records=1224058 err_reads=0 corrupt_records=0
WRITE_DONE elapsed=32.0s acked=929174 unique_acked=929174 dup_acked=0 errors=4 seals=2 max_zero_streak=0s max_acked=Some(929173)
METADATA_CHECK extents=62 sealed_or_flushed=61 flushed_with_s3_key=61 gaps=0
READ_VERIFY scanned=929174 verified_acked=929174/929174 verified_unacked=0 missing_acked=0 corrupted=0
CHAOS_VERIFY_RESULT: PASS
"""
        parsed = parse_chaos_output(sample)
        self.assertTrue(parsed["bench_pass"])
        self.assertEqual(parsed["metrics"]["verified_acked"], 929174.0)
        self.assertEqual(parsed["metrics"]["live_ok_records"], 1224058.0)
        self.assertEqual(parsed["metrics"]["max_zero_streak_s"], 0.0)
        self.assertEqual(parsed["metrics"]["flushed_extents"], 61.0)
        self.assertEqual(parsed["invariants"]["missing_acked"], 0)
        self.assertEqual(parsed["invariants"]["corrupted"], 0)
        self.assertEqual(parsed["invariants"]["offset_gaps"], 0)

        self.assertTrue(chaos_case_ok(parsed, live_reader=True))

    def test_chaos_rejects_false_pass_and_requires_live_progress_when_enabled(self) -> None:
        sample = (
            "WRITE_DONE acked=10 unique_acked=10 dup_acked=0\n"
            "METADATA_CHECK extents=1 gaps=0\n"
            "READ_VERIFY verified_acked=10/10 missing_acked=0 corrupted=0\n"
            "CHAOS_VERIFY_RESULT: PASS\n"
        )
        self.assertTrue(chaos_case_ok(parse_chaos_output(sample), live_reader=False))
        self.assertFalse(chaos_case_ok(parse_chaos_output(sample), live_reader=True))
        for field, invalid in [
            ("unique_acked=10", "unique_acked=0"), ("dup_acked=0", "dup_acked=1"),
            ("10/10", "9/10"), ("10/10", "10/11"), ("10/10", "10"),
            ("READ_VERIFY", ""), ("gaps=0", ""), ("extents=1", "extents=0"),
            ("missing_acked=0", "missing_acked=1"), ("corrupted=0", ""),
            ("WRITE_DONE", "WRITE_DONE dup_acked=1\nWRITE_DONE"),
            ("PASS", "PASS\nCHAOS_VERIFY_RESULT: FAIL"),
        ]:
            with self.subTest(field=field, invalid=invalid):
                parsed = parse_chaos_output(sample.replace(field, invalid))
                self.assertFalse(chaos_case_ok(parsed, live_reader=False))
        for live in [
            "ok_reads=0 ok_records=1 corrupt_records=0",
            "ok_reads=1 ok_records=0 corrupt_records=0",
            "ok_reads=1 ok_records=1 corrupt_records=1",
            "ok_reads=1 ok_records=1",
        ]:
            parsed = parse_chaos_output(f"LIVE_READ_DONE {live}\n{sample}")
            self.assertFalse(chaos_case_ok(parsed, live_reader=True))

    def test_parse_density_output_uniform_and_skewed(self) -> None:
        skew_sample = """
CREATE_DONE elapsed=31.90s created=10000/10000 failed=0 dist={"9.134.132.135:9801": 3334} first_err=None
  sec     ops/s      MB/s   errors  bp_sealed    avg(ms)   p99(ms)  p99.9(ms)
    5s    201000    196.29        0          0       3.70     18.80      24.10
   10s    204074    199.29        0          0       3.90     23.60      31.50
DENSITY_SUMMARY streams_created=10000/10000 avg_ops=202537 avg_mb=197.79 total_appends=6076110 (hot=5164693 warm=850655 idle=60762) errors=0 bp_sealed=0
"""
        parsed = parse_density_output(skew_sample)
        self.assertTrue(parsed["invariants"]["summary_found"])
        self.assertEqual(parsed["metrics"]["create_elapsed_s"], 31.9)
        self.assertEqual(parsed["metrics"]["ops_s"], 202537.0)
        self.assertEqual(parsed["metrics"]["mb_s"], 197.79)
        self.assertEqual(parsed["metrics"]["p99_ms"], 23.6)
        self.assertEqual(parsed["metrics"]["hot_appends"], 5164693.0)
        self.assertEqual(parsed["metrics"]["bp_sealed"], 0.0)

    def test_kafka_live_requires_progress_and_continuous_offsets(self) -> None:
        latency = "0 errors  0 reconn  |  avg 1ms  p50 1ms  p99 2ms  p99.9 3ms  max 4ms\n"
        produce = "TOTAL PRODUCE 409601 rec/s 400 MB/s 409601 ops/s 122880300 records " + latency
        consume = "TOTAL CONSUME 616 rec/s 0.60 MB/s 1 poll/s 184740 records " + latency
        check = "LIVE CHECK stalled=0 discontinuities=0 skipped=0 peak_partition_lag=256\n"
        reports = produce + consume
        stalled = reports + check.replace("stalled=0", "stalled=1")
        lossy = reports + check.replace("discontinuities=0 skipped=0", "discontinuities=1 skipped=98")
        self.assertFalse(kafka_case_ok(parse_kafka_output(stalled), "both"))
        self.assertFalse(kafka_case_ok(parse_kafka_output(lossy), "both"))
        self.assertEqual(parse_kafka_output(lossy)["metrics"]["skipped_records"], 98)
        self.assertFalse(kafka_case_ok(parse_kafka_output(reports), "both"))
        self.assertFalse(kafka_case_ok(parse_kafka_output(produce + check), "both"))
        self.assertFalse(kafka_case_ok(parse_kafka_output(produce + consume.replace("184740", "0") + check), "both"))
        healthy = produce + consume.replace("184740", "122880250") + check
        self.assertTrue(kafka_case_ok(parse_kafka_output(healthy), "both"))
        self.assertTrue(kafka_case_ok(parse_kafka_output(produce), "produce"))
        self.assertTrue(kafka_case_ok(parse_kafka_output(consume), "consume"))

    def test_parse_profiling_outputs(self) -> None:
        pipe_sample = """
  TOTAL        347600 ops/s   339.45 MB/s  10428000 appends  0 errors  0 reconn  |  avg 172us  p99 275us  p99.9 310us  max 512us
"""
        pipe = parse_pipeline_output(pipe_sample)
        self.assertTrue(pipe["invariants"]["summary_found"])
        self.assertEqual(pipe["metrics"]["ops_s"], 347600.0)
        self.assertAlmostEqual(pipe["metrics"]["p99_ms"], 0.275, places=4)

        kafka_sample = """
  TOTAL PRODUCE      695510 rec/s   679.21 MB/s      695510 ops/s  17387750 records  0 errors  0 reconn  |  avg 1.2ms  p50 1.1ms  p99 2.6ms  p99.9 7.3ms  max 46.0ms
  TOTAL CONSUME      695130 rec/s   678.84 MB/s         256 poll/s  17378250 records  0 errors  0 reconn  |  avg 4.1ms  p50 4.1ms  p99 9.5ms  p99.9 12.2ms  max 41.8ms
  TOTAL E2E      produce->consume latency (17378250 samples)  |  avg 13.7ms  p50 13.0ms  p99 28.9ms  p99.9 41.0ms  max 92.4ms
"""
        kf = parse_kafka_output(kafka_sample)
        self.assertTrue(kf["invariants"]["summary_found"])
        self.assertEqual(kf["metrics"]["ops_s"], 695510.0)
        self.assertEqual(kf["metrics"]["consume_rec_s"], 695130.0)
        self.assertEqual(kf["metrics"]["e2e_p99_ms"], 28.9)
        self.assertEqual(kf["invariants"]["produce_errors"], 0)

        crit_sample = """
store_append_single/payload/64B
                        time:   [1.00 us 1.01 us 1.02 us]
                        thrpt:  [59.80 MiB/s 60.49 MiB/s 61.10 MiB/s]
store_append_single/payload/1KiB
                        time:   [1.48 us 1.50 us 1.52 us]
                        thrpt:  [643.10 MiB/s 651.87 MiB/s 660.00 MiB/s]
"""
        cr = parse_criterion_output(crit_sample)
        self.assertTrue(cr["invariants"]["summary_found"])
        self.assertAlmostEqual(cr["metrics"]["mb_s"], 651.87, places=2)
        self.assertAlmostEqual(cr["metrics"]["store_append_single_payload_64B_median_us"], 1.01, places=2)

    def test_parse_prometheus_text(self) -> None:
        prom = """
# HELP en_memory_process_rss_bytes Process RSS in bytes
# TYPE en_memory_process_rss_bytes gauge
en_memory_process_rss_bytes 2147483648
en_extents_total{state="mutable"} 10000
en_extents_total{state="immutable"} 12
en_extents_total{state="flushed"} 84
en_s3_flushes_total{status="ok"} 1.5e2
en_s3_flushes_total{status="error"} 0
en_weird_nan NaN
"""
        parsed = parse_prometheus_text(prom)
        self.assertEqual(sum_metric(parsed, "en_memory_process_rss_bytes"), 2147483648.0)
        self.assertEqual(sum_metric(parsed, "en_extents_total", {"state": "mutable"}), 10000.0)
        self.assertEqual(sum_metric(parsed, "en_s3_flushes_total", {"status": "ok"}), 150.0)
        self.assertEqual(sum_metric(parsed, "en_weird_nan"), 0.0)


if __name__ == "__main__":
    unittest.main()
