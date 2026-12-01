"""Offline checks for the benchmark's scoring, result contracts, and load windows."""
import io
import itertools
import json
import math
import threading
import unittest
from unittest.mock import patch

import measure


class RecallBenchmarkTests(unittest.TestCase):
    def test_graded_ranking_and_judged_positive_denominator(self):
        qrels = {"high": 3, "low": 1, "judged-negative": 0}
        result = measure.metrics(qrels, ["unknown", "low"], 2)
        self.assertEqual(result["recall@2"], 0.5)
        self.assertEqual(result["mrr@2"], 0.5)
        self.assertAlmostEqual(result["ndcg@2"], 1 / math.log2(3) / (7 + 1 / math.log2(3)))
        self.assertTrue(all(value == 0 for value in measure.metrics(qrels, [], 2).values()))

    def test_unjudged_inputs_can_pool_but_cannot_score(self):
        fixture = json.loads((measure.ROOT / "fixture.json").read_text(encoding="utf-8"))
        records, queries = measure.expand(fixture)
        query = queries[0]
        qrels = query.pop("qrels")
        self.assertEqual(measure.validate_dataset(records, queries, require_qrels=False),
                         measure.DIMENSIONS)
        with self.assertRaisesRegex(AssertionError, "positive qrel required"):
            measure.validate_dataset(records, queries)
        query["qrels"] = qrels
        self.assertEqual(measure.validate_dataset(records, queries), measure.DIMENSIONS)

    def test_review_pool_deduplicates_without_revealing_routes_or_ranks(self):
        queries = [{"qid": "q", "intent": "Find the maintenance action", "qrels": {"b": 3}}]
        docs = {"a": {"body": "one"}, "b": {"body": "two"}, "c": {"body": "three"}}
        rows = [
            {"qid": "q", "mode": "four", "ids": ["b", "a"], "elapsed_ms": 3},
            {"qid": "q", "mode": "time", "ids": ["c", "b"], "elapsed_ms": 2},
        ]
        pool = measure.review_pool(rows, queries, docs, "frozen")
        reversed_rows = [dict(row, ids=list(reversed(row["ids"]))) for row in reversed(rows)]
        self.assertEqual(pool, measure.review_pool(reversed_rows, queries, docs, "frozen"))
        self.assertEqual(set(pool[0]), {"qid", "intent", "candidates"})
        self.assertCountEqual(pool[0]["candidates"],
                              [{"record_id": rid, "body": doc["body"]} for rid, doc in docs.items()])

    def test_quality_relation_qualifies_seed_declarations_and_members(self):
        def entry(rid):
            return {"record_id": rid}

        class Server:
            last_status = 200

            def call(self, *args, **kwargs):
                return {"visible_seq": 7, "seeds": [entry("seed")], "neighbors": [
                    {"declarations": [entry("edge")], "members": [entry("valid"), entry("foreign")]},
                    {"declarations": [entry("foreign")], "members": [entry("excluded")]},
                ]}, 1.0

        docs = {rid: {"scope": ["live"]} for rid in ("seed", "edge", "valid", "excluded")}
        docs["foreign"] = {"scope": ["foreign"]}
        query = {"qid": "q", "entity": {}}
        row = measure.sample(Server(), query, "relation", "quality", 0, 7, 10, docs)
        self.assertEqual(row["ids"], ["valid"])
        self.assertTrue(row["ok"])
        docs["seed"]["scope"] = ["foreign"]
        row = measure.sample(Server(), query, "relation", "quality", 0, 7, 10, docs)
        self.assertEqual(row["ids"], [])
        row = measure.sample(Server(), query, "relation", "quality", 0, 8, 10, docs)
        self.assertEqual(row["error_code"], "cut_mismatch")

    def test_two_client_windows_separate_resource_deltas_and_rejections(self):
        both_clients = threading.Barrier(2, timeout=2)
        queries = [{"qid": qid} for qid in ("a", "b")]

        def run(q, mode, phase, block):
            if phase == "load" and block == 0:
                both_clients.wait()
            busy = phase == "load" and mode == "four" and q["qid"] == "b"
            return {
                "mode": mode, "phase": phase, "round": block, "qid": q["qid"],
                "status": 429 if busy else 200, "elapsed_ms": 3.0 if busy else 1.0,
                "error_code": "busy" if busy else None, "ok": not busy, "problem": None,
            }

        cpu = itertools.count(0, 0.01)
        output = io.StringIO()
        with patch.object(measure, "rss_kib", return_value=1024):
            report, invalid = measure.route_load(run, queries, 2, 2, 2, 0, lambda _pid: next(cpu), output)
        self.assertFalse(invalid)
        modes = list(measure.ROUTES)
        self.assertEqual([row["mode"] for row in report["windows"]], modes + modes[::-1])
        four = report["by_route"]["four"]
        self.assertEqual((four["attempts"], four["successes"]), (8, 4))
        self.assertEqual(four["error_code_counts"], {"busy": 4})
        self.assertEqual(four["all_attempt_ms"]["p99"], 3.0)
        self.assertEqual(four["successful_ms"]["p99"], 1.0)
        deltas = report["route_window_resource_deltas"]["relation_added_to_three"]
        self.assertEqual([row["sampled_peak_rss_kib_delta"] for row in deltas], [0, 0])
        self.assertTrue(all(abs(row["cpu_ms_per_attempt_delta"]) < 1e-9 for row in deltas))
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(sum(row["phase"] == "load" for row in rows), len(modes) * 8)


if __name__ == "__main__":
    unittest.main()
