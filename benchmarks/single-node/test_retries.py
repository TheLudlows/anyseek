"""Verify HTTP retry boundaries specific to single-node acceptance."""
import io
import unittest
from unittest.mock import patch

from measure import Evidence, ingest_load_batch, oid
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
    def test_ingest_replays_nested_busy_and_preserves_partial_commit(self):
        records = [{"record_id": key, "operation_id": oid(1, key)} for key in ("a", "b")]
        receipts = [{"record_id": key, "seq": seq} for seq, key in enumerate(("a", "b"), 1)]
        items = [{"code": "committed", "operation_id": record["operation_id"], "receipt": receipt}
                 for record, receipt in zip(records, receipts)]
        stopped = {"error": {"code": "busy"}, "results": [items[0], {
            "code": "not_attempted", "operation_id": records[1]["operation_id"],
        }]}
        server = Server([(429, stopped), (200, {"results": items})])
        evidence = Evidence(None, io.StringIO())
        with patch("measure.time.sleep"):
            _, row, confirmed = ingest_load_batch(evidence, server, "hot", records, True, None)
        self.assertTrue(row["success"])
        self.assertEqual(confirmed, receipts)
        self.assertEqual([r["status"] for r in evidence.samples[("load", "hot_ingest")]], [429, 200])
        self.assertIs(server.bodies[0], server.bodies[1])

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


if __name__ == "__main__":
    unittest.main()
