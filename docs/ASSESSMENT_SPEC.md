# CSI SMART TECH | BACKEND DEVELOPER INTERN ASSESSMENT (V3)

> Verbatim conversion of `Factory_Traffic_Bay_Interlock_Assessment_docx.pdf`. This is the source of truth. Do not edit the requirement text.

# Industrial IoT Technical Assessment: Factory Floor Traffic & Bay Interlock System

**Time Limit:** 5–6 Hours
**Primary Focus:** Event-Driven Backend, Concurrency, Fault Tolerance
**Secondary Focus:** Functional Operational Dashboard
**Submission:** Source Code + README.md + API Collection/Docs

**Evaluation Note:** This assessment is designed to evaluate how you prioritize safety, data consistency, and clean architecture under a realistic 5–6 hour engineering window. Partial submissions are fully accepted and evaluated. Focus on building a solid, well-structured core rather than rushing every feature. Submit whatever you have completed within the timeframe, and clearly document any remaining items in your README. md.

---

## 1. Industry Context & Architecture

You are building an internal Factory Logistics & Bay Interlock System for a manufacturing plant. Forklifts, material-handling AGVs, delivery trucks, and emergency vehicles share narrow internal corridors at Junction A (with Junctions B–D planned next—your domain engine and UI should not hardcode Junction A).

**Required Architectural Separation:**

- **Transport Layer:** REST API (MQTT optional/bonus).
- **Domain Engine:** Framework-agnostic state machine, scheduling, and safety invariants (testable without HTTP or a browser).
- **Persistence Layer:** PostgreSQL / MySQL / SQLite (junction state + audit log must survive restarts).
- **Controller Adapter:** Simulates physical PLC/signal controllers.

## 2. Hard Safety Invariants (Non-Negotiable)

1. **No Conflicting Greens:** NORTH+SOUTH and EAST+WEST must never be GREEN simultaneously.
2. **Mandatory Clearance Sequence:** GREEN → YELLOW (5s) → ALL_RED (2s) → GREEN. Direct GREEN → GREEN transitions are forbidden.
3. **No Direct State Writes:** Clients submit intents/commands (e.g., MANUAL_GREEN_REQUEST), never raw signal states.
4. **Desired vs. Actual State:** Sending a command to a controller does not mean it executed. Track `desired_state` and `actual_state` separately; if they diverge or a command times out, enter DEGRADED / FAIL_SAFE.

## 3. Backend Scope

### A. Idempotent Telemetry Ingestion (`POST /api/telemetry/events`)

- Handle `VEHICLE_ARRIVED` and `VEHICLE_CLEARED` events (`event_id`, `vehicle_id`, `vehicle_type`: EMERGENCY > TRUCK > FORKLIFT > EMPLOYEE_VEHICLE, `sequence_no`, `timestamp`).
- Reject malformed payloads, deduplicate by `event_id`, handle out-of-order `sequence_no`s safely, and ensure queues never drop below 0.

### B. Deterministic Scheduling & Non-Blocking Timers

- Score phases using Queue Size + Vehicle Priority + Wait Time + Starvation Protection (document your formula).
- Never use blocking `sleep()` calls inside HTTP request handlers.

### C. Emergency Preemption & Manual Override Arbitration

- **Emergency:** Immediately triggers a safe transition (YELLOW → ALL_RED → GREEN) for the emergency direction.
- **Manual Override** (`POST /api/junctions/:id/commands`): Support `MANUAL_GREEN_REQUEST` and `RETURN_TO_AUTOMATIC`.
- Document your policy for conflicting operator commands, an EMERGENCY arriving during MANUAL mode, and manual override expiration.

### D. Concurrency & Controller Simulation

- **Concurrency:** Events arriving milliseconds apart must not corrupt the state machine. Implement and document a concurrency strategy (e.g., per-junction queue/actor, DB row locking, or optimistic locking).
- **Controller & Audit APIs:**
  - `POST /api/controller/ack` (simulate ACK, NACK, OFFLINE, delayed ACK).
  - `GET /api/junctions/:id/history` (filterable immutable audit log).
  - `POST /api/junctions` (create/configure a new junction dynamically).
- **Crash Recovery (Design + Basic Persistence):** Persist current mode, queues, and audit logs across restarts. Document in README.md how your system would recover if killed mid-transition.

## 4. Frontend Scope

Build a clean, responsive **Operator Console** (React, Next.js, Vue, or similar) that demonstrates real frontend state management, API integration, and UX clarity:

1. **Live Intersection & Telemetry View:**
   - Visual intersection showing `desired_signals` vs. `actual_signals`, queue counts, active mode (AUTOMATIC, MANUAL, EMERGENCY, DEGRADED), and controller status.
   - Real-time updates without page reload (Polling, SSE, or WebSocket).
2. **Operator Control & Simulation Panel:**
   - Trigger vehicle arrivals/clearances, emergency vehicles, manual overrides, and controller ACK/NACK/OFFLINE responses.
   - Include a 1-click **"Concurrent Stress Test"** button that fires 4–5 rapid events (e.g., Truck + Emergency + Manual Override) so evaluators can visually verify race-condition handling.
3. **Filterable Audit & Event History:**
   - Display the backend audit log with client- or server-side filtering by event type, direction, or mode.
4. **Junction Management & Error Handling:**
   - Allow switching between junctions (and creating a new junction like Junction B via a form).
   - Display clear loading states, optimistic/disabled button states during transitions, and graceful error banners when the backend is offline or a command is rejected.

## 5. Mandatory README.md Sections

1. **Architecture & Concurrency Strategy:** Domain separation and race-condition prevention.
2. **Scheduling & State Machine:** Scoring formula and transition rules.
3. **Crash Recovery Protocol:** How state persists and how mid-transition crashes should be handled.
4. **Assumptions / Questions / Requirement Issues:** Ambiguities, edge cases, and trade-offs made.
5. **Implementation Status & Next Steps:** What is completed, partially implemented, and what you would build next.
6. **AI / Tool Usage:** Which AI tools were used and for what.
