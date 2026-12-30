"""A local, durable task queue for specialized agent workers (Python 3.10+)."""
from contextlib import contextmanager
import json
import sqlite3
import time
import uuid

ROLES = ("planner", "developer", "researcher", "reviewer", "qa")
TERMINAL = ("completed", "failed", "cancelled")


class Conflict(RuntimeError):
    """An action no longer matches the task's current state."""


class Queue:
    def __init__(self, path):
        self.path = str(path)
        with self._write() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY, role TEXT NOT NULL, objective TEXT NOT NULL,
                state TEXT NOT NULL, attempts INTEGER DEFAULT 0,
                max_attempts INTEGER NOT NULL, token TEXT, worker TEXT,
                lease_until REAL, checkpoint TEXT, output TEXT, evidence TEXT,
                review_required INTEGER NOT NULL, error TEXT, created REAL NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,
                kind TEXT NOT NULL, detail TEXT NOT NULL, at REAL NOT NULL
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS waiting ON tasks(state, role, created)")

    @contextmanager
    def _write(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def _event(self, db, task_id, kind, detail=""):
        db.execute("INSERT INTO events(task_id,kind,detail,at) VALUES(?,?,?,?)",
                   (task_id, kind, detail, time.time()))

    def submit(self, role, objective, *, max_attempts=2, review_required=True):
        if role not in ROLES or not isinstance(objective, str) or not objective.strip():
            raise ValueError("A known role and nonempty objective are required")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 10:
            raise ValueError("max_attempts must be an integer from 1 to 10")
        if type(review_required) is not bool:
            raise ValueError("review_required must be boolean")
        task_id = uuid.uuid4().hex
        with self._write() as db:
            db.execute("""INSERT INTO tasks(id,role,objective,state,max_attempts,
                       review_required,created) VALUES(?,?,?,'queued',?,?,?)""",
                       (task_id, role, objective, max_attempts, int(review_required), time.time()))
            self._event(db, task_id, "queued", role)
        return task_id

    def _expire(self, db, now):
        for row in db.execute("SELECT * FROM tasks WHERE state='running' AND lease_until<=?", (now,)).fetchall():
            state = "queued" if row["attempts"] < row["max_attempts"] else "failed"
            db.execute("""UPDATE tasks SET state=?, token=NULL, worker=NULL,
                       lease_until=NULL, error='worker lease expired' WHERE id=?""",
                       (state, row["id"]))
            self._event(db, row["id"], "lease_expired", state)

    def claim(self, role, worker, *, lease_seconds=60):
        if role not in ROLES or not isinstance(worker, str) or not worker.strip():
            raise ValueError("A known role and worker name are required")
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError("lease_seconds must be 1–3600")
        with self._write() as db:
            now = time.time()
            self._expire(db, now)
            row = db.execute("""SELECT * FROM tasks WHERE state='queued' AND role=?
                             ORDER BY created,id LIMIT 1""", (role,)).fetchone()
            if row is None:
                return None
            token = uuid.uuid4().hex
            db.execute("""UPDATE tasks SET state='running', attempts=attempts+1,
                       token=?, worker=?, lease_until=?, error=NULL WHERE id=?""",
                       (token, worker, now + lease_seconds, row["id"]))
            self._event(db, row["id"], "claimed", worker)
            return dict(db.execute("SELECT * FROM tasks WHERE id=?", (row["id"],)).fetchone())

    @staticmethod
    def _owned(db, task_id, token):
        row = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not row or row["state"] != "running" or row["token"] != token or row["lease_until"] <= time.time():
            raise Conflict("Task is not leased to this worker")
        return row

    def checkpoint(self, task_id, token, content, *, lease_seconds=60):
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError("lease_seconds must be 1–3600")
        encoded = json.dumps(content, allow_nan=False)
        with self._write() as db:
            self._owned(db, task_id, token)
            db.execute("UPDATE tasks SET checkpoint=?, lease_until=? WHERE id=?",
                       (encoded, time.time() + lease_seconds, task_id))
            self._event(db, task_id, "checkpoint")

    def finish(self, task_id, token, output, evidence):
        if not isinstance(evidence, list) or not evidence or any(
                not isinstance(item, str) or not item.strip() for item in evidence):
            raise ValueError("At least one evidence reference is required")
        encoded = json.dumps(output, allow_nan=False)
        with self._write() as db:
            row = self._owned(db, task_id, token)
            state = "awaiting_review" if row["review_required"] else "completed"
            db.execute("""UPDATE tasks SET state=?, output=?, evidence=?, token=NULL,
                       lease_until=NULL WHERE id=?""", (state, encoded, json.dumps(evidence), task_id))
            self._event(db, task_id, state)

    def fail(self, task_id, token, reason):
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("Failure reason is required")
        with self._write() as db:
            row = self._owned(db, task_id, token)
            state = "queued" if row["attempts"] < row["max_attempts"] else "failed"
            db.execute("""UPDATE tasks SET state=?, error=?, token=NULL,worker=NULL,
                       lease_until=NULL WHERE id=?""", (state, reason, task_id))
            self._event(db, task_id, "attempt_failed", state)

    def review(self, task_id, *, reviewer, approve, reason):
        if type(approve) is not bool or not all(isinstance(x, str) and x.strip() for x in (reviewer, reason)):
            raise ValueError("A reviewer, explicit boolean decision and reason are required")
        with self._write() as db:
            row = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if not row or row["state"] != "awaiting_review":
                raise Conflict("Task is not awaiting review")
            if reviewer == row["worker"]:
                raise Conflict("The producing worker cannot approve or review its own output")
            state = "completed" if approve else "failed"
            db.execute("UPDATE tasks SET state=?, error=? WHERE id=?",
                       (state, None if approve else reason, task_id))
            self._event(db, task_id, "review_approved" if approve else "review_rejected",
                        json.dumps({"reviewer": reviewer, "reason": reason}))

    def cancel(self, task_id):
        with self._write() as db:
            row = db.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()
            if not row or row["state"] in TERMINAL:
                raise Conflict("Task cannot be cancelled")
            db.execute("UPDATE tasks SET state='cancelled',token=NULL,lease_until=NULL WHERE id=?", (task_id,))
            self._event(db, task_id, "cancelled")

    def get(self, task_id):
        with self._write() as db:
            self._expire(db, time.time())
            row = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                raise KeyError(task_id)
            result = dict(row)
            result.pop("token")
            for key in ("checkpoint", "output", "evidence"):
                if result[key] is not None:
                    result[key] = json.loads(result[key])
            return result

    def events(self, task_id):
        with self._write() as db:
            self._expire(db, time.time())
            return [dict(row) for row in db.execute(
                "SELECT * FROM events WHERE task_id=? ORDER BY seq", (task_id,))]
