# Submission Pack

Use this file to fill in the CSI Smart Tech submission form. It is not required to run the
project; the canonical documentation is `README.md` and `docs/`.

## 1. Repository

- Repo URL: `https://github.com/<your-username>/factory-interlock` (create a **public** repo and push, see section 6).
- Live demo: not required. Runs locally in two commands (section 4).

## 2. Short project summary (one paragraph, paste in the "about" field)

Factory Floor Traffic & Bay Interlock System: an event-driven backend plus operator console for a
manufacturing plant where forklifts, AGVs, trucks and emergency vehicles share a junction. It ingests
telemetry idempotently, schedules phases with a documented scoring formula and starvation protection,
enforces hard safety invariants (no conflicting greens, GREEN -> YELLOW 5s -> ALL_RED 2s -> GREEN),
tracks desired vs actual controller state with fail-safe DEGRADED handling, arbitrates manual overrides
against emergencies, survives crashes, and streams live state to a React operator console. Built with
FastAPI, SQLite (Postgres optional), and React + Vite, with 24 automated tests.

## 3. Technical summary (paste in the "technical summary" field)

Architecture is split into four layers with one job each: transport (`api.py`, `schemas.py`), a
framework-agnostic domain engine (`domain/`, time passed in as `now`, no HTTP/DB/asyncio imports),
persistence (`db.py` behind a `Repo` interface with SQLite and Postgres adapters), and a simulated PLC
adapter (`controller.py`).

Safety is enforced in one place: only `JunctionEngine._enter()` changes desired signals, and every
change passes `check_signals` (no two conflicting axes green) and `check_transition` (only
GREEN -> YELLOW -> ALL_RED -> GREEN). Yellow >= 5s and all-red >= 2s are validated at junction
creation. Clients submit telemetry or intents, never raw signal colours.

Concurrency: each junction is an actor guarded by one `asyncio.Lock`, so events that arrive
milliseconds apart serialise inside the state machine. A `junctions.version` optimistic lock rejects
concurrent writes, and the runtime retries a `ConcurrencyError` by reloading the row version (bounded,
last-writer-wins). Timers run in one background task that ticks every 250 ms; no handler blocks or
sleeps.

Fault tolerance: every mutation is persisted before the controller is commanded (write-ahead). A
command stays pending until the controller ACKs/NACKs/times out; divergence or timeout moves the
junction to DEGRADED and drives it to ALL_RED through the legal sequence. On restart, persisted
`actual` is discarded, a legal command is re-issued, and nothing advances until the controller
confirms. Idempotent telemetry (by `event_id`) and out-of-order detection (monotonic `sequence_no`
per vehicle) keep queues consistent; operator commands accept idempotency keys and replay their
original result.

Scheduling: deterministic per-axis score = queue size + weighted priority (EMERGENCY 100, TRUCK 4,
FORKLIFT 3, EMPLOYEE 1) + wait time + starvation term, with a switch margin for hysteresis and
min/max green bounds. Emergencies preempt immediately through the safe sequence; manual overrides are
single-holder, expire, and are preempted by emergencies.

Frontend: a React + Vite operator console shows desired vs actual signals, queues, mode and controller
status; it triggers arrivals/emergencies/manual/ACK/NACK/OFFLINE and a one-click concurrent stress test,
filters the immutable audit log, and manages junctions. Live audit batches arrive over Server-Sent
Events with a polling fallback. The append-only audit log is enforced by SQLite triggers.

Testing: 24 pytest tests cover invariant fuzzing, dedupe/stale handling, emergency preemption, manual
policy, NACK/timeout/divergence fail-safe, crash recovery, concurrent ingestion, ConcurrencyError
retry, command idempotency, tombstone pruning, SSE, the MQTT guard, and the HTTP API end to end.

## 4. How to run (short)

```bash
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pytest -q
uvicorn app.main:app --port 8000    # open http://localhost:8000
```

A prebuilt `frontend/dist/` is included. To rebuild the UI after changing it:

```bash
cd frontend && npm install && npm run build
```

Optional: `POSTGRES_DSN` for Postgres, `MQTT_BROKER` (+ `pip install paho-mqtt`) for MQTT.

## 5. Known limitations (be upfront)

- Postgres and MQTT are code-complete behind guards but were not run against a live server/broker in
  the dev environment; treat them as integration-untested.
- The SSE stream carries audit batches; the visual state snapshot is still polled once per second.
- Optimistic-lock retry is last-writer-wins across processes.
- Vehicle tombstone pruning trades a very old replay being re-accepted for bounded memory.

## 6. Publish the repo (commands)

```bash
cd factory-interlock            # this project root
git init
git add .
git commit -m "Factory traffic and bay interlock: backend, React console, tests, docs"
git branch -M main
git remote add origin https://github.com/<your-username>/factory-interlock.git
git push -u origin main
```

Then in GitHub: Settings -> General -> make the repository public (or grant the review team access),
and confirm `frontend/dist/` and `README.md` are present.

## 7. Pre-submission checklist

- [ ] `cd backend && pytest -q` passes (24 tests).
- [ ] `cd frontend && npm run build` succeeds (or rely on the shipped `dist/`).
- [ ] App runs: `uvicorn app.main:app` then open http://localhost:8000 and click "Concurrent Stress Test".
- [ ] `git status` shows no `node_modules/`, `*.db`, `.venv/`, or `__pycache__/` (see `.gitignore`).
- [ ] No secrets committed (no passwords, tokens, DSNs with credentials).
- [ ] `README.md` section 6 matches your own record of AI/tool usage.
- [ ] Repository is public (or shared with the reviewers).
- [ ] Paste the summary from sections 2 and 3 into the form.

## 8. Likely form questions and suggested answers

- Time spent: state your actual hours. The work is scoped for 5-6 hours of a senior engineer; list
  what you personally did versus what was AI-assisted (see README section 6).
- What would you do next with more time: authentication and operator roles, push full snapshots over
  SSE/WebSocket, run Postgres in CI with migrations, metrics and a Postman/Bruno collection, and a
  controller watchdog.
- Hardest part: keeping the safety invariants unbypassable while still handling desired/actual
  divergence and crash recovery; the engine routes every change through two invariant checks and the
  write-ahead persist-then-dispatch order.
