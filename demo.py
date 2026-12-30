"""Run a deterministic delegated task using only local, trusted Python."""
import hashlib
import json
import tempfile
from pathlib import Path
from queuecore import Queue

def main():
    with tempfile.TemporaryDirectory() as temp:
        queue = Queue(Path(temp) / "tasks.sqlite")
        task_id = queue.submit("qa", "Calculate and verify the SHA-256 of a sample string")
        task = queue.claim("qa", "checksum-worker")
        sample = b"hello"
        digest = hashlib.sha256(sample).hexdigest()
        queue.checkpoint(task_id, task["token"], {"phase": "hashed"})
        queue.finish(task_id, task["token"], {"sha256": digest}, ["input:hello"])
        expected = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        # Local deterministic check; no AI service and no claim of human approval.
        queue.review(task_id, reviewer="known-vector-checker",
                     approve=digest == expected, reason="Compared against known SHA-256 test vector")
        print(json.dumps({"task": queue.get(task_id), "events": queue.events(task_id)}, indent=2))
        assert queue.get(task_id)["state"] == "completed"

if __name__ == "__main__":
    main()
