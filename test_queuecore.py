import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from queuecore import Queue, Conflict, ROLES

class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "tasks.db"
        self.q = Queue(self.path)

    def start(self, **kwargs):
        tid = self.q.submit("developer", "Write a local function", **kwargs)
        job = self.q.claim("developer", "worker-1")
        return tid, job["token"]

    def test_all_roles(self):
        for role in ROLES:
            tid = self.q.submit(role, "Check a file")
            self.assertEqual(self.q.claim(role, role)["id"], tid)

    def test_no_matching_role(self):
        self.q.submit("planner", "Plan")
        self.assertIsNone(self.q.claim("qa", "q"))

    def test_persistent_checkpoint(self):
        tid, token = self.start()
        self.q.checkpoint(tid, token, {"step": 2})
        self.assertEqual(Queue(self.path).get(tid)["checkpoint"], {"step": 2})

    def test_review_flow(self):
        tid, token = self.start()
        self.q.finish(tid, token, {"result": 1}, ["test:unit"])
        self.assertEqual(self.q.get(tid)["state"], "awaiting_review")
        self.q.review(tid, reviewer="reviewer-1", approve=True, reason="checked")
        self.assertEqual(self.q.get(tid)["state"], "completed")
        self.assertEqual([x["kind"] for x in self.q.events(tid)],
                         ["queued", "claimed", "awaiting_review", "review_approved"])

    def test_self_review_rejected(self):
        tid, token = self.start()
        self.q.finish(tid, token, "result", ["test"])
        with self.assertRaises(Conflict):
            self.q.review(tid, reviewer="worker-1", approve=True, reason="checked")

    def test_review_rejection(self):
        tid, token = self.start()
        self.q.finish(tid, token, "result", ["test"])
        self.q.review(tid, reviewer="other", approve=False, reason="found defect")
        self.assertEqual(self.q.get(tid)["error"], "found defect")
        self.assertEqual(self.q.get(tid)["state"], "failed")

    def test_evidence_required(self):
        tid, token = self.start()
        with self.assertRaises(ValueError):
            self.q.finish(tid, token, "result", [])
        self.assertEqual(self.q.get(tid)["state"], "running")

    def test_cancel_fences_worker(self):
        tid, token = self.start()
        self.q.cancel(tid)
        with self.assertRaises(Conflict):
            self.q.finish(tid, token, "late", ["test"])
        self.assertEqual(self.q.get(tid)["state"], "cancelled")

    def test_bounded_retries(self):
        tid, token = self.start(max_attempts=2)
        self.q.fail(tid, token, "transient")
        token2 = self.q.claim("developer", "other")["token"]
        with self.assertRaises(Conflict):
            self.q.fail(tid, token, "stale")
        self.q.fail(tid, token2, "again")
        self.assertEqual(self.q.get(tid)["state"], "failed")
        self.assertIsNone(self.q.claim("developer", "third"))

    def test_lease_recovery(self):
        with patch("queuecore.time.time", return_value=100):
            tid = self.q.submit("qa", "check")
            job = self.q.claim("qa", "old", lease_seconds=5)
            self.q.checkpoint(tid, job["token"], {"saved": True}, lease_seconds=5)
        with patch("queuecore.time.time", return_value=106):
            new = self.q.claim("qa", "new")
            self.assertEqual(new["id"], tid)
            self.assertEqual(self.q.get(tid)["checkpoint"], {"saved": True})
            with self.assertRaises(Conflict):
                self.q.finish(tid, job["token"], "stale", ["test"])
            self.q.finish(tid, new["token"], "ok", ["test"])

    def test_expired_last_attempt(self):
        with patch("queuecore.time.time", return_value=20):
            tid = self.q.submit("qa", "check", max_attempts=1)
            self.q.claim("qa", "old", lease_seconds=1)
        with patch("queuecore.time.time", return_value=22):
            self.assertEqual(self.q.get(tid)["state"], "failed")

    def test_atomic_claim(self):
        self.q.submit("qa", "check")
        with ThreadPoolExecutor(max_workers=4) as pool:
            jobs = list(pool.map(lambda i: Queue(self.path).claim("qa", str(i)), range(4)))
        self.assertEqual(sum(j is not None for j in jobs), 1)

    def test_opt_out_of_review(self):
        tid, token = self.start(review_required=False)
        self.q.finish(tid, token, "ok", ["test"])
        self.assertEqual(self.q.get(tid)["state"], "completed")

    def test_lease_token_not_disclosed_in_status(self):
        tid, _ = self.start()
        self.assertNotIn("token", self.q.get(tid))

    def test_bad_input(self):
        with self.assertRaises(ValueError):
            self.q.submit("unknown", "test")
        with self.assertRaises(ValueError):
            self.q.submit("qa", "test", max_attempts=0)

if __name__ == "__main__":
    unittest.main()
