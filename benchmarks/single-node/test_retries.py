"""Verify HTTP evidence and retry boundaries specific to single-node acceptance."""
import io
import signal
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from measure import Evidence, api, load_batch, oid, path_for, service, verify_capacity_workload
from recovery import service_control


class Server:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.bodies = []

    def call(self, method, path, body, allowed):
        self.bodies.append(body)
        self.last_status, response = next(self.responses)
        return response, 1.0


class RetryTests(unittest.TestCase):
    def test_batch_replays_busy_and_preserves_partial_commit(self):
        records = [{"record_id": key, "operation_id": oid(1, key)} for key in ("a", "b")]
        receipts = [{"record_id": key, "seq": seq} for seq, key in enumerate(("a", "b"), 1)]
        items = [{"code": "applied", "operation_id": record["operation_id"], "receipt": receipt}
                 for record, receipt in zip(records, receipts)]
        stopped = {"results": [items[0], {
            "code": "busy", "operation_id": records[1]["operation_id"],
        }]}
        server = Server([(200, stopped), (429, {"code": "busy"}), (200, {"results": items})])
        evidence = Evidence(None, io.StringIO())
        with patch("measure.time.sleep"):
            _, row, confirmed = load_batch(evidence, server, "hot", records, True, None)
        self.assertTrue(row["success"])
        self.assertEqual(confirmed, receipts)
        self.assertEqual([r["status"] for r in evidence.samples[("load", "hot_batch")]], [200, 429, 200])
        self.assertTrue(all(body is server.bodies[0] for body in server.bodies))

    def test_snapshot_retries_original_control_but_retains_integrity_error(self):
        server = Server([(503, {"code": "outcome_unknown"}), (429, {"code": "busy"}),
                         (503, {"code": "storage_error"})])
        body = {"operation_id": oid(1, "snapshot")}
        evidence = Evidence(None, io.StringIO())
        with patch("recovery.time.sleep"):
            reply, row, _ = service_control(evidence, server, "backup", "snapshot", "/service-backups", body)
        self.assertEqual(reply["code"], "storage_error")
        self.assertFalse(row["success"])
        self.assertEqual(len(server.bodies), 3)
        self.assertTrue(all(request is body for request in server.bodies))


class ServiceEvidenceTests(unittest.TestCase):
    def test_reopen_requires_requested_sigkill(self):
        for prior_exit in (0, None):
            with self.subTest(prior_exit=prior_exit):
                server = Mock()
                server.p.poll.return_value = prior_exit
                server.p.wait.return_value = -signal.SIGKILL
                root = Path("unused")
                evidence = Evidence(root, io.StringIO())
                report = {}
                with patch("measure.Server", return_value=server), patch("measure.collect_resources"):
                    run = service(None, root / "data", root, "load_and_measure", [], evidence, report, kill=True)
                    if prior_exit is None:
                        with run:
                            pass
                    else:
                        with self.assertRaisesRegex(RuntimeError, "before requested SIGKILL"):
                            with run:
                                pass
                server.close.assert_called_once()
                if prior_exit is None:
                    server.p.kill.assert_called_once()
                    self.assertEqual(report["processes"]["load_and_measure"]["exit"], "SIGKILL")
                else:
                    server.p.kill.assert_not_called()
                    self.assertNotIn("exit", report["processes"]["load_and_measure"])

    def test_shutdown_timeout_does_not_replace_workload_error(self):
        for status, expected in ((503, "verify_hot_point rejected: 503"), (200, "shutdown timed out")):
            with self.subTest(status=status):
                server = Server([(status, {"code": "recovery_required"} if status == 503 else {})])
                server.close = Mock(side_effect=RuntimeError("shutdown timed out"))
                root = Path("unused")
                evidence = Evidence(root, io.StringIO())
                report = {}
                with patch("measure.Server", return_value=server), patch("measure.collect_resources"):
                    with self.assertRaisesRegex(RuntimeError, expected) as failure:
                        with service(
                            None, root / "data", root, "same_version_reopen", [], evidence, report,
                        ) as (active, _):
                            api(evidence, active, "capacity_reopen", "verify_hot_point", "GET", "/doc/known")
                self.assertEqual(report["processes"]["same_version_reopen"]["teardown_error"],
                                 "RuntimeError: shutdown timed out")
                if status == 503:
                    self.assertIn("recovery_required", str(failure.exception))
                    self.assertIn("Service teardown: RuntimeError: shutdown timed out", failure.exception.__notes__)


class CapacityEvidenceTests(unittest.TestCase):
    def test_failed_and_slow_reads_stay_in_ontime_fraction(self):
        evidence = Evidence(None, io.StringIO())
        path = path_for("hot") + "/doc/known"
        for status, duration in ((200, 100), (429, 1), (200, 101), (503, 150)):
            evidence.event(phase="mixed", operation="point", path=path, start_s=0, end_s=1,
                           http_ms=duration, success=status == 200, busy=status == 429)
        row = evidence.summary(path_prefix=path_for("hot") + "/")["mixed"]["point"]
        self.assertEqual((row["successful"], row["ok_within_100ms"], row["ok_within_100ms_fraction"]), (2, 1, .25))
        self.assertEqual(row["latency_ms"]["p99_ms"], 101)
        self.assertEqual(row["all_attempt_latency_ms"]["p99_ms"], 150)

    def test_hot_queries_must_succeed_and_actually_overlap_writes(self):
        evidence = Evidence(None, io.StringIO())
        for phase in ("hot_only", "mixed", "capacity_reopen"):
            for name in ("point", "lexical", "vector", "hybrid_filtered"):
                evidence.event(phase=phase, operation=name, path=path_for("hot") + "/doc/known",
                               start_s=2, end_s=3, success=True, busy=False)
        for name in ("group_replace", "async_write", "record_delete"):
            evidence.event(phase="mixed", operation=name, path=path_for("hot") + "/batch",
                           start_s=1, end_s=2, success=True, busy=False)
        with self.assertRaisesRegex(RuntimeError, "overlapped"):
            verify_capacity_workload(evidence)
        write = evidence.samples[("mixed", "async_write")][0]
        write["end_s"] = 2.1
        self.assertEqual(verify_capacity_workload(evidence), 4)
        point = evidence.samples[("mixed", "point")][0]
        point["path"] = path_for("peer") + "/doc/known"
        with self.assertRaisesRegex(RuntimeError, "mixed/point"):
            verify_capacity_workload(evidence)


if __name__ == "__main__":
    unittest.main()
