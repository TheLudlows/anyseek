"""Check that checkpoint and query attribution use the actual observed windows."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from mixed_rebuild import checkpoint_attribution


class CheckpointAttributionTests(unittest.TestCase):
    def test_join_uses_http_identity_patch_interval_and_valid_clock(self):
        with TemporaryDirectory() as temp:
            log = Path(temp) / "server.log"
            sample = " queue_wall_us=7 work_wall_us=24 thread_cpu_us=unavailable"
            log.write_text(
                "[DEBUG anyseek_maintenance_attribution] record_checkpoint_attribution seq=4096 "
                "begin_unix_us=1000 end_unix_us=1024" + sample + "\n"
                "[DEBUG anyseek_maintenance_attribution] record_checkpoint_attribution seq=4096 "
                "begin_unix_us=502000 end_unix_us=502024" + sample + "\n"
                "[DEBUG anyseek_maintenance_attribution] record_maintenance_attribution "
                "phase=background_capture_locked seq=4096 begin_unix_us=501000 end_unix_us=501024 elapsed_us=24\n"
                "[DEBUG anyseek_maintenance_attribution] record_query_dispatch_attribution "
                "request_id=serverid worker_queue_us=105\n"
                "[DEBUG anyseek_maintenance_attribution] record_query_attribution "
                "request_id=serverid begin_unix_us=501004 capture_wait_us=8 capture_hold_us=2\n",
                encoding="utf-8",
            )
            rows = {
                "peer.checkpoint": [{"start_s": .5, "end_s": 1.0, "success": True}],
                "peer.hybrid": [{"request_id": "clientid", "response_request_id": "serverid",
                                 "http_ms": 20.0, "status": 200, "operation": "peer.hybrid",
                                 "start_s": .5, "end_s": .52}],
            }
            data = checkpoint_attribution(log, rows, 0, (0, 0), (0, 0))
            self.assertEqual([row["peer_patch_overlap"] for row in data["encoding"]], [False, True])
            self.assertIsNone(data["encoding"][1]["thread_cpu_us"])
            query, = data["operations"]["peer.hybrid"]["slowest_examples"]
            self.assertTrue(query["peer_encoding_overlap"])
            self.assertEqual(query["capture_wait_overlapping_peer_locked_phases"], ["background_capture_locked"])
            self.assertEqual(query["engine_timing_us"], {"worker_queue_us": 105, "capture_wait_us": 8, "capture_hold_us": 2})
            drifted = checkpoint_attribution(log, rows, 0, (0, 0), (3_000_000, 0))
            self.assertFalse(drifted["clock_aligned"])
            self.assertIsNone(drifted["operations"]["peer.hybrid"]["slowest_examples"][0]["peer_encoding_overlap"])


if __name__ == "__main__":
    unittest.main()
