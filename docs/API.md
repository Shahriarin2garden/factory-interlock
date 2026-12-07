# API Reference (curl collection)

Base URL `http://localhost:8000`. Errors use `{"error": {"code": "...", "message": "..."}}`. Interactive docs: `/docs` (Swagger). A ready-to-import Postman collection covering every endpoint is in [`factory-interlock.postman_collection.json`](factory-interlock.postman_collection.json).

```bash
# health
curl localhost:8000/api/health

# list / get / create junction
curl localhost:8000/api/junctions
curl localhost:8000/api/junctions/A
curl -X POST localhost:8000/api/junctions -H 'content-type: application/json' \
  -d '{"id":"B","name":"Junction B","config":{"min_green_s":8,"axes":{"NS":["NORTH","SOUTH"],"EW":["EAST","WEST"]}}}'

# telemetry (idempotent by event_id; statuses ACCEPTED | DUPLICATE | STALE)
curl -X POST localhost:8000/api/telemetry/events -H 'content-type: application/json' -d '{
  "junction_id":"A","event_id":"evt-1","event_type":"VEHICLE_ARRIVED","vehicle_id":"truck-7",
  "vehicle_type":"TRUCK","direction":"NORTH","sequence_no":1,"timestamp":"2026-12-06T10:00:00Z"}'
curl -X POST localhost:8000/api/telemetry/events -H 'content-type: application/json' -d '{
  "junction_id":"A","event_id":"evt-2","event_type":"VEHICLE_CLEARED","vehicle_id":"truck-7",
  "vehicle_type":"TRUCK","direction":"NORTH","sequence_no":2,"timestamp":"2026-12-06T10:00:09Z"}'

# operator commands: MANUAL_GREEN_REQUEST | RETURN_TO_AUTOMATIC | RESET_FAULT
# optional idempotency_key makes retries safe (replaying the same key returns the original result)
curl -X POST localhost:8000/api/junctions/A/commands -H 'content-type: application/json' \
  -d '{"type":"MANUAL_GREEN_REQUEST","direction":"EAST","duration_s":30,"operator_id":"op-1","idempotency_key":"cmd-1"}'
curl -X POST localhost:8000/api/junctions/A/commands -H 'content-type: application/json' -d '{"type":"RETURN_TO_AUTOMATIC"}'

# real-time audit stream (Server-Sent Events); each message is {"type":"AUDIT_BATCH","events":[...]}
curl -N localhost:8000/api/junctions/A/events

# simulate the PLC: ACK | NACK | OFFLINE | ONLINE | DELAYED_ACK (optional command_id, delay_ms, reported_signals, auto_ack)
curl -X POST localhost:8000/api/controller/ack -H 'content-type: application/json' -d '{"junction_id":"A","result":"NACK"}'
curl -X POST localhost:8000/api/controller/ack -H 'content-type: application/json' -d '{"junction_id":"A","result":"DELAYED_ACK","delay_ms":2000}'

# audit log: filters type (comma list), direction, mode, since, until, limit, offset
curl 'localhost:8000/api/junctions/A/history?type=PHASE_CHANGE,MODE_CHANGE&mode=EMERGENCY&limit=50'
```

| Status | Meaning |
|---|---|
| 200 | OK (telemetry duplicates and stale events are also 200 with a status field) |
| 201 | Junction created |
| 404 | Unknown junction |
| 409 | Command rejected (`MANUAL_CONFLICT`, `MODE_LOCKED`, `NOT_DEGRADED`, `CONTROLLER_OFFLINE`, `JUNCTION_EXISTS`, `CONCURRENT_MODIFICATION`) |
| 422 | Malformed payload, unknown direction, invalid config |

## Alternative transports and storage

- **SSE:** `GET /api/junctions/:id/events` streams audit batches as `text/event-stream`. Client reconnects on drop; the UI also polls `GET /api/junctions/:id` once a second for the visual snapshot.
- **MQTT (bonus):** set `MQTT_BROKER` (optional `MQTT_PORT`, `MQTT_TOPIC`, `MQTT_USERNAME`, `MQTT_PASSWORD`) and `pip install paho-mqtt`. Publish the same JSON body as `POST /api/telemetry/events` to `MQTT_TOPIC` (default `factory/telemetry`). Events go through the same idempotent ingestion path.
- **Postgres:** set `POSTGRES_DSN`, pre-create the schema from the DDL in `backend/app/db.py`, and `pip install psycopg2-binary`. Without it the app uses SQLite (`IOT_DB_PATH`, default `backend/data/junctions.db`).
