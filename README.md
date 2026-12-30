# KILL Agent Framework

An early-stage, dependency-free Python building block for reliable local agent delegation, designed for modest hardware. It persists tasks and runtime events in SQLite and supports five role-based queues: planner, developer, researcher, reviewer and QA.

## Run

Python 3.10 or newer; no API keys or package installation needed.

```sh
python demo.py
python -m unittest -v
```

The example computes a known SHA-256 test vector, records a checkpoint and evidence reference, then runs a separate deterministic review. It uses a temporary database and does not contact any external service.

## What works

- Persist role, objective, state, attempts, checkpoints and results across restarts.
- Atomically claim work, with a bounded lease and stale-worker fencing.
- Recover expired leases and retry failures up to a configured limit.
- Cancel tasks; late worker completion cannot overwrite cancellation.
- Record evidence references and require a review decision by default.
- Inspect actual task state and an ordered event history.

## Integration

Create a `Queue("tasks.sqlite")`, submit an objective with `submit(role, objective)`, and have a trusted worker call `claim(role, worker)`. Use the returned task ID and lease token to checkpoint, finish or fail the work. A reviewer calls `review(id, reviewer=..., approve=..., reason=...)`. Use one worker by default for low-memory systems; additional workers may claim tasks concurrently. The database coordinates claims, not the worker process limit.

## Scope and security

This is a queue library, not an autonomous assistant or model provider. Worker handlers and process supervision must be supplied by the integrating app. Evidence references are recorded, not independently validated. The review gate checks workflow state and distinct worker labels, not authenticated identity; callers must be trusted. A cancellation fences database writes, but does not terminate a worker process or undo outside effects. Do not give workers unrestricted tools or network access. Do not put passwords, API keys or personal data in tasks, events or the database. Treat databases as private local files. No external automation status is claimed.

## Development

The regression suite covers role routing, restart persistence, atomic claims, lease expiry, retry limits, cancellation, evidence validation and review gating. Contributions should include a reproducible test for behavior changes. This is a new project; community adoption and external maintenance history have not yet been established.
