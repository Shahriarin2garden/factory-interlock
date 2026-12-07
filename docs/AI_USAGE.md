# AI / Tool Usage

This project was built with AI assistance and human review. This page records it honestly, as the
assessment requires.

## Tools used

- **Claude (Anthropic):** initial scaffold drafted from the assessment PDF: the four-layer
  architecture, the first domain engine, initial tests, a vanilla-JS console and early docs.
- **opencode (AI coding agent, CLI):** the current revision: React + Vite operator console with
  Server-Sent Events, `ConcurrencyError` retry and the `Repo`/SQLite/Postgres adapters, command
  idempotency keys, vehicle tombstone pruning, optional MQTT transport, plus new/updated tests and docs.
- **Human author:** reviewed every change, made the safety-first design decisions, ran the tests and
  live smoke tests, and prepared this submission.

## How AI was used, by area

| Area | AI role | Verification |
|---|---|---|
| Architecture and layer split | drafted, human-approved | reviewed against the spec |
| Safety invariants, scoring, state machine | AI-drafted, human-guided | invariant fuzz + behaviour tests |
| Concurrency (per-junction lock, optimistic version) | AI-assisted | concurrency and retry tests |
| Persistence (`Repo`, SQLite, Postgres) | AI-assisted | SQLite exercised by tests; Postgres integration-untested |
| Operator console (React + Vite, SSE) | AI-assisted | `npm run build`, manual smoke test |
| Tests | AI-assisted | human ran the full suite |
| Documentation | AI-drafted from the code | human-reviewed |

## Verification performed

- `pytest -q` -> 24 passing in a clean virtualenv.
- `npm run build` -> succeeds (prebuilt `frontend/dist/` ships in the repo).
- Live `uvicorn` smoke test: `/api/health`, static UI, live SSE batches, and the documented curl
  flow (`ACCEPTED` then `DUPLICATE`, manual command, junction snapshot).

## Not performed

- No live PostgreSQL server or MQTT broker was available in the development environment, so those
  adapters are code-complete but integration-untested. This is also noted in `README.md` sections 4-5.

## Notes

- No AI tool had access to secrets or production systems.
- All AI-generated code was reviewed. The author understands the implementation and is prepared to
  explain, debug and modify any part of it during the technical review.
