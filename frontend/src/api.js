const BASE = '';

export async function api(path, opts = {}) {
  const res = await fetch(`${BASE}/api${path}`, {
    headers: { 'Content-Type': 'application/json', ...opts.headers },
    ...opts,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error((body.error && body.error.message) || `request failed ${res.status}`);
    err.code = body.error && body.error.code;
    err.status = res.status;
    throw err;
  }
  return body;
}

export function openSSE(junctionId, onMessage, onError) {
  const es = new EventSource(`${BASE}/api/junctions/${junctionId}/events`);
  es.onmessage = (e) => {
    try { onMessage(JSON.parse(e.data)); } catch (_) { onMessage(e.data); }
  };
  es.onerror = (err) => { onError(err); es.close(); };
  return es;
}

export const EVENT_TYPES = [
  'VEHICLE_ARRIVED', 'VEHICLE_CLEARED', 'EVENT_STALE', 'EVENT_DUPLICATE',
  'PHASE_CHANGE', 'MODE_CHANGE', 'MANUAL_GREEN_REQUEST', 'RETURN_TO_AUTOMATIC',
  'MANUAL_EXPIRED', 'MANUAL_PREEMPTED', 'COMMAND_REJECTED',
  'CONTROLLER_COMMAND_SENT', 'CONTROLLER_ACK', 'CONTROLLER_NACK',
  'CONTROLLER_OFFLINE', 'CONTROLLER_ONLINE', 'COMMAND_TIMEOUT',
  'FAULT_RESET', 'RECOVERY_START',
];
