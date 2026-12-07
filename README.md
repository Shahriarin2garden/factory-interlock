# Factory Floor Traffic & Bay Interlock System

Backend-first implementation of the CSI Smart Tech intern assessment (V3). The full assignment text is in [`docs/ASSESSMENT_SPEC.md`](docs/ASSESSMENT_SPEC.md). Requirement-to-code mapping is in [`docs/REQUIREMENTS_TRACE.md`](docs/REQUIREMENTS_TRACE.md). API examples are in [`docs/API.md`](docs/API.md). The submission summary and checklist are in [`docs/SUBMISSION.md`](docs/SUBMISSION.md).

## Run it

```bash
# 1. backend
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pytest -q                                   # domain, runtime and API tests

# 2. frontend (React + Vite). There is no separate dev server needed for the demo:
cd ../frontend
npm install
npm run build                               # outputs frontend/dist, served by the backend
cd ../backend
uvicorn app.main:app --reload --port 8000   # API + operator console
# open http://localhost:8000
```

For live frontend development with hot reload run `npm run dev` in `frontend/` (Vite proxies `/api` to port 8000). A prebuilt `frontend/dist/` ships with the repo, so you can skip the npm step and go straight to `uvicorn` if you only want to run it.

SQLite file: `backend/data/junctions.db` (override with `IOT_DB_PATH`). Junction `A` is seeded on first start.

Optional integrations:

- Postgres instead of SQLite: set `POSTGRES_DSN` (e.g. `host=localhost dbname=factory user=app password=app`) and pre-create the tables with the DDL in `backend/app/db.py`. `pip install psycopg2-binary`.
- MQTT ingestion (bonus): `pip install paho-mqtt`, set `MQTT_BROKER` (optional `MQTT_PORT`, `MQTT_TOPIC`, `MQTT_USERNAME`, `MQTT_PASSWORD`). Publish the same JSON payload as `POST /api/telemetry/events` to the topic. If paho is missing the transport is skipped and REST keeps working.

## Layout

```
backend/app/domain/   framework-agnostic engine: state machine, scoring, invariants (no HTTP, no DB)
backend/app/db.py     persistence: Repo interface + SQLite and Postgres adapters (state snapshot, append-only audit log, processed event ids)
backend/app/controller.py  simulated PLC adapter
backend/app/runtime.py     per-junction lock, persistence with ConcurrencyError retry, timer loop, SSE pub/sub
backend/app/mqtt.py        optional MQTT telemetry transport (bonus)
backend/app/api.py, schemas.py, main.py   transport layer (FastAPI) including the SSE stream
backend/tests/        pytest suite
frontend/             React + Vite operator console (src/), built into dist/ and served by the backend
docs/                 spec, API doc, requirement trace
AGENTS.md             rules for AI agents continuing this project
```

## 1. Architecture & Concurrency Strategy

Four layers, each with one job:

| Layer | Code | Rule |
|---|---|---|
| Transport | `api.py`, `schemas.py` | Validates payloads, maps errors to HTTP. No business rules. |
| Domain engine | `domain/` | Pure Python. Time comes in as `now`, so it is deterministic and testable with a fake clock. |
| Persistence | `db.py` | SQLite or Postgres behind a `Repo` interface. State, audit rows and processed event ids are written in one transaction. |
| Controller adapter | `controller.py` | Fake PLC. The engine only emits commands and consumes ACK/NACK/OFFLINE responses. |

**Concurrency.** Each junction is an actor in practice: one `asyncio.Lock` per junction in `runtime.py` serialises every mutation (telemetry, commands, controller responses, timer ticks). Inside the lock the engine runs synchronously, so two events that arrive milliseconds apart are applied one after another and can never interleave inside the state machine. On top of that, `junctions.version` is an optimistic lock checked on every save, so a second process writing the same row fails loudly (`CONCURRENT_MODIFICATION`) instead of corrupting state. `_commit_with_retry` catches that `ConcurrencyError`, reloads the current row version and retries a bounded number of times (last-writer-wins across processes; documented in section 4). Different junctions never block each other. Proven by `test_concurrent_events_do_not_corrupt_state` (81 parallel events including a duplicate) and `test_commit_retries_after_optimistic_lock_conflict`.

**Non-blocking timers.** There is no `sleep()` in any handler. A single background task ticks every 250 ms and asks each engine to advance if a timer is due. HTTP handlers only submit work and return. The operator console receives audit batches over Server-Sent Events (`GET /api/junctions/:id/events`); polling is kept as a fallback for the live state snapshot, so the UI updates without a page reload.

**No direct state writes.** There is no endpoint that accepts a signal colour. Clients send telemetry or intents. Only `JunctionEngine._enter()` changes `desired` signals, and it runs every change through `check_signals` and `check_transition`.

## 2. Scheduling & State Machine

**Phases.** `GREEN(axis) -> YELLOW(axis, 5s) -> ALL_RED(2s) -> GREEN(next axis)`. Anything else raises `SafetyViolation`, which is blocked, audited and pushes the junction into DEGRADED. Yellow and all-red durations are validated at junction creation (>= 5s and >= 2s). A new GREEN is only allowed out of a full ALL_RED, so GREEN to GREEN across axes cannot happen.

**Modes.** `AUTOMATIC`, `MANUAL`, `EMERGENCY`, `DEGRADED`.

**Desired vs actual.** Every desired change becomes a command (`<junction>-<n>`) that stays `pending` until the controller answers. The engine does not advance to the next phase while a command is pending. Then:

- ACK: `actual = reported_signals` (or the commanded signals). If reported differs from commanded, DEGRADED (`STATE_DIVERGENCE`).
- NACK: DEGRADED (`CONTROLLER_NACK`).
- No answer within `ack_timeout_s` (3s): DEGRADED (`COMMAND_TIMEOUT`).
- Late ACK for an old command id: ignored and audited.

**DEGRADED / fail-safe.** The junction walks to ALL_RED through the legal sequence (GREEN to YELLOW to ALL_RED), holds there, and rejects manual commands. The operator sends `RESET_FAULT` once the controller is ONLINE and the junction is in ALL_RED.

**Scoring** (per axis, computed from the queued vehicles, `domain/scoring.py`):

```
score = w_queue    * queue_size
      + w_priority * sum(priority_weight(vehicle))
      + w_wait     * longest_wait_s
      + w_starv    * max(0, longest_wait_s - starvation_after_s)
priority_weight: EMERGENCY 100, TRUCK 4, FORKLIFT 3, EMPLOYEE_VEHICLE 1
defaults: w_queue 1, w_priority 2, w_wait 0.5, w_starv 5, starvation_after_s 30
```

Switch rules while GREEN in AUTOMATIC mode, all deterministic (ties go to the axis name that sorts first):

1. Never leave GREEN before `min_green_s` (10s).
2. Switch if the other axis has waiting vehicles and `score_other > score_current + switch_margin` (2.0, hysteresis against flapping).
3. Force a switch at `max_green_s` (45s) if anyone waits on the other axis.
4. If nobody waits on the other axis, stay GREEN.

Starvation protection is the last term (score grows without bound after 30s) plus rule 3 as a hard cap.

**Emergency.** An EMERGENCY arrival sets mode EMERGENCY. If its axis is not green, the engine goes to YELLOW immediately (min green ignored), then ALL_RED, then GREEN for that axis. If several emergencies wait on different axes, the earliest arrival is served first. When no emergency is queued, the mode returns to AUTOMATIC.

**Operator command policy.**

- Conflicting operators: one manual override holder at a time. The same `operator_id` can replace or extend its own request. A different operator gets `409 MANUAL_CONFLICT` until the holder returns to automatic or the override expires. Anyone may send `RETURN_TO_AUTOMATIC` (safety bias: releasing control is always allowed).
- EMERGENCY during MANUAL: the emergency wins. Manual is cancelled (`MANUAL_PREEMPTED` in the audit log), not paused. Manual requests are rejected with `MODE_LOCKED` while EMERGENCY or DEGRADED.
- Expiration: every manual request has `duration_s` (default 30, capped at 300). At expiry the mode returns to AUTOMATIC (`MANUAL_EXPIRED`). The current green is kept, then normal scoring takes over.
- Manual requests still go through YELLOW and ALL_RED. The operator asks for an outcome, never a signal state.
- Idempotency: commands may carry an `idempotency_key`. Replaying the same key returns the original result (success or rejection) and writes one `COMMAND_DUPLICATE` audit row instead of applying the command again. Keys are kept in the junction state snapshot (last 1000 per junction) so this survives restarts.

## 3. Crash Recovery Protocol

What survives a restart: junction state (mode, phase, desired, queues, vehicle sequence tombstones with their last-seen time, pending command, manual override, fault, and recent command idempotency keys), the audit log, and processed event ids. Everything is saved in one SQLite/Postgres transaction after each mutation, and the state is saved before the command is dispatched to the controller (write-ahead), so the database is never behind what the controller was told.

On startup, `JunctionRuntime.start()` loads each junction and calls `engine.recover()`:

1. Persisted `actual` is discarded (set to UNKNOWN). The controller is the only truth about what the lights show.
2. Pending command is dropped and re-issued.
3. If the persisted phase was GREEN, the engine sends YELLOW for that axis. That is legal whether the controller still shows GREEN or already moved to YELLOW.
4. If it was YELLOW or ALL_RED, the full timer restarts (never shorter than required).
5. Expired manual overrides are cleared. DEGRADED stays DEGRADED until an operator resets it.
6. Queues are kept as is, a `RECOVERY_START` audit row is written, and normal ticking resumes. No phase advances until the first ACK confirms `actual`.

Killed mid-transition cases: crash after saving but before dispatch (controller never got the command: recovery re-sends a legal command); crash after dispatch but before save cannot happen because of write-ahead ordering. Tested in `test_crash_recovery_resumes_safely`.

Production hardening (not built): controller watchdog that drops to ALL_RED/flashing on heartbeat loss, and a read-back of actual signals from the PLC at boot.

## 4. Assumptions / Questions / Requirement Issues

- The spec event has no direction field, but a queue needs one. Assumed `direction` is part of the payload, plus `event_type` and `junction_id`.
- `sequence_no` is assumed to be monotonic **per vehicle**. An event with `sequence_no <=` the last processed one for that vehicle is `STALE`: audited, never applied. This makes a late ARRIVED after a CLEARED harmless. If sequence is global per sensor, the dedupe key would change.
- `timestamp` is stored but not used for ordering or wait time (sensor clocks drift). Wait time uses server receive time.
- A CLEARED for an unknown vehicle is accepted, removes nothing, and queues never go below zero.
- The spec says "Junction A with B to D next". Axes and directions are per-junction config (`config.axes`), the engine never references "A", NORTH or EAST by name.
- "ACK/NACK/OFFLINE/delayed ACK" is read as the operator playing the PLC. A `auto_ack` flag makes the simulator answer by itself so the demo runs hands-free. Turn it off in the console to watch desired and actual diverge.
- Added commands beyond the spec: `RESET_FAULT` (needed to leave DEGRADED) and the `ONLINE` controller result.
- Dedupe memory: last 5000 event ids per junction are in the state snapshot, older ids are checked in the `processed_events` table.
- Command idempotency keeps only the last 1000 keys per junction (in the state snapshot). A very old key that has been evicted would be treated as new, so clients that retry across a long window should keep their own keys stable and recent.
- Vehicle sequence tombstones are pruned for vehicles that are no longer queued once they are older than `vehicle_retention_s` (default 3600s). Pruning is what bounds memory; the trade-off is that a replay of a sequence number older than retention for an already-cleared vehicle would be accepted again. Queued vehicles are never pruned, so a live vehicle cannot have its arrival time reset by a stale event.
- Cross-process optimistic-lock retry is last-writer-wins: after a `ConcurrencyError` the runtime reloads the row version and re-saves its in-memory state. This is safe for the single-writer-per-junction actor model; genuinely concurrent writers to the same junction would need row-level locking or per-junction advisory locks.
- Postgres is supported behind the `Repo` interface (`POSTGRES_DSN`); the DDL lives in `backend/app/db.py`. SQLite remains the zero-setup default.
- SQLite is the zero-setup default and Postgres is selected with `POSTGRES_DSN`. The primary deployment is a single process; the optimistic lock plus `ConcurrencyError` retry also tolerates a second writer, but resolution is last-writer-wins (see above).
- Question for the reviewers: should an EMERGENCY on the already-green axis extend green indefinitely? Current behaviour: yes, until cleared.

## 5. Implementation Status & Next Steps

Done:
- Idempotent telemetry ingestion with validation, dedupe, stale handling, non-negative queues
- Engine with safe sequence, invariants, scoring, emergency preemption, manual arbitration and expiry
- Desired vs actual tracking, ACK/NACK/OFFLINE/delayed ACK, DEGRADED fail-safe and reset
- Dynamic junction creation, filterable append-only audit log (SQLite triggers block UPDATE/DELETE)
- Persistence plus recovery protocol, per-junction concurrency control, retry on `ConcurrencyError`
- `Repo` interface with SQLite and Postgres adapters (Postgres selected via `POSTGRES_DSN`)
- Command idempotency keys with replay of both success and rejection results
- Bounded vehicle sequence tombstones ("tombstone pruning") that never evict queued vehicles
- Optional MQTT telemetry transport (bonus) that feeds the same ingestion path
- Operator console rebuilt in React + Vite: intersection view (desired vs actual), queues, modes, controller status, simulation panel, stress test, audit filters, junction switcher and creation, error banners, disabled states, SSE live updates with polling fallback
- 24 automated tests (invariant fuzzing, dedupe, preemption, manual policy, fail-safe, recovery, concurrency retry, idempotency, tombstone pruning, SSE, MQTT guard, API)

Partial:
- SSE streams audit batches and the UI polls the state snapshot once per second for the visual. A future version could push full snapshots over SSE and drop polling entirely.

Next:
1. Auth and operator roles, so `operator_id` is verified rather than supplied by the client.
2. Push full state snapshots over SSE/WebSocket and remove the polling fallback.
3. Metrics (queue wait times, preemption counts) and a Postman/Bruno collection.
4. Run the Postgres adapter in CI against a real instance and add a migration runner.
5. Controller watchdog that drops to ALL_RED on heartbeat loss, and a read-back of actual signals at boot.

## 6. AI / Tool Usage

The project was built with heavy AI assistance and human review. This section records it honestly.

- Baseline: the original scaffold (architecture split, first engine, tests, vanilla-JS console and docs) was drafted with Claude (Anthropic) from the assessment PDF.
- Current revision: an AI coding agent (opencode) implemented the remaining roadmap items end to end:
  - React + Vite operator console with a small store, replacing the vanilla JS page, plus Server-Sent Events for live audit updates (polling kept as a state fallback).
  - `ConcurrencyError` retry (`_commit_with_retry`) and a `Repo` interface with SQLite and Postgres adapters (`POSTGRES_DSN`).
  - Command idempotency keys, bounded vehicle sequence tombstones with pruning, and an optional MQTT telemetry transport.
  - New/updated pytest coverage for concurrency retry, idempotency, pruning, SSE and the MQTT guard.
- Verification done by the agent: `pytest -q` (24 passing) for the backend and `npm run build` for the frontend. The Postgres adapter and MQTT transport are covered by unit-level guards only; they were not exercised against a live Postgres server or MQTT broker in this environment (none was available), so treat them as code-complete but integration-untested.
- A human should still do the final review pass (requirements vs `docs/REQUIREMENTS_TRACE.md`, a live smoke test of the console, and confirming the tool list above matches their own record before submitting).
