import { useState, useEffect, useCallback, useRef } from 'react';
import { api, EVENT_TYPES } from './api';
import { useSSE } from './hooks/useSSE';

const STATUS_MAP = {
  AUTOMATIC: 'm-AUTOMATIC',
  MANUAL: 'm-MANUAL',
  EMERGENCY: 'm-EMERGENCY',
  DEGRADED: 'm-DEGRADED',
};

export default function App() {
  const [junctions, setJunctions] = useState([]);
  const [jid, setJid] = useState(null);
  const [snap, setSnap] = useState(null);
  const [history, setHistory] = useState([]);
  const [bannerKind, setBannerKind] = useState('');
  const [bannerMsg, setBannerMsg] = useState('');
  const [offline, setOffline] = useState(false);
  const [busy, setBusy] = useState(0);
  const [fType, setFType] = useState('');
  const [fDir, setFDir] = useState('');
  const [fMode, setFMode] = useState('');
  const seqMap = useRef({});

  const banner = useCallback((kind, msg) => {
    setBannerKind(kind);
    setBannerMsg(msg || '');
  }, []);

  const apiCall = useCallback(async (path, opts = {}) => {
    let res;
    try {
      res = await api(path, opts);
      if (offline) { setOffline(false); banner(''); }
      const el = document.getElementById('conn-status');
      if (el) el.textContent = 'live';
      return res;
    } catch (e) {
      setOffline(true);
      const el = document.getElementById('conn-status');
      if (el) el.textContent = 'offline';
      banner('err', 'Backend is offline. Retrying...');
      throw e;
    }
  }, [offline, banner]);

  const act = useCallback(async (label, fn) => {
    setBusy(b => b + 1);
    try {
      const r = await fn();
      setBannerMsg('');
      await poll();
      return r;
    } catch (e) {
      if (!offline) banner('err', `Rejected (${label}): ${e.message}`);
    } finally {
      setBusy(b => b - 1);
    }
  }, [offline, banner, poll]);

  const loadJunctions = useCallback(async () => {
    const js = await apiCall('/junctions');
    setJunctions(js);
    if (!jid && js.length) setJid(js[0].id);
  }, [apiCall, jid]);

  const poll = useCallback(async () => {
    if (!jid) return;
    try {
      const s = await apiCall(`/junctions/${jid}`);
      setSnap(s);
    } catch (e) {
      if (!offline) banner('err', e.message);
    }
  }, [jid, apiCall, offline]);

  const loadHistory = useCallback(async () => {
    if (!jid) return;
    const params = new URLSearchParams({ limit: '100' });
    if (fType) params.set('type', fType);
    if (fDir) params.set('direction', fDir);
    if (fMode) params.set('mode', fMode);
    try {
      const rows = await apiCall(`/junctions/${jid}/history?${params}`);
      setHistory(rows);
    } catch (_) {}
  }, [jid, fType, fDir, fMode, apiCall, offline]);

  const onSSE = useCallback((batch) => {
    const events = batch.events || [];
    setHistory(prev => {
      const next = [...events, ...prev];
      return next.slice(0, 500);
    });
    if (jid) poll();
  }, [jid, poll]);

  const { close: closeSSE } = useSSE(jid, onSSE, Boolean(jid));

  useEffect(() => {
    loadJunctions().then(() => loadHistory());
    const id1 = setInterval(poll, 1000);
    const id2 = setInterval(loadHistory, 2500);
    return () => { clearInterval(id1); clearInterval(id2); closeSSE(); };
  }, [jid, loadJunctions, poll, loadHistory, closeSSE]);

  useEffect(() => {
    if (jid) loadHistory();
  }, [jid, fType, fDir, fMode, loadHistory]);

  const uid = useCallback(() => crypto.randomUUID?.() || String(Math.random()).slice(2) + Date.now(), []);

  const sendEvent = useCallback((direction, vtype, etype, vid, seq) => {
    return apiCall('/telemetry/events', {
      method: 'POST',
      body: JSON.stringify({
        junction_id: jid, event_id: uid(), event_type: etype, vehicle_id: vid,
        vehicle_type: vtype, direction, sequence_no: seq, timestamp: new Date().toISOString(),
      }),
    });
  }, [jid, apiCall, uid]);

  const cmd = useCallback((c) => apiCall(`/junctions/${jid}/commands`, {
    method: 'POST', body: JSON.stringify({ ...c, idempotency_key: uid() }),
  }), [jid, apiCall, uid]);

  const ack = useCallback((result, extra = {}) => apiCall('/controller/ack', {
    method: 'POST', body: JSON.stringify({ junction_id: jid, result, ...extra }),
  }), [jid, apiCall]);

  const actions = {
    arrive: () => sendEvent(document.getElementById('dir-sel')?.value, document.getElementById('vt-sel')?.value, 'VEHICLE_ARRIVED', 'V-' + Math.random().toString(36).slice(2, 7), 1),
    emergency: () => sendEvent(document.getElementById('dir-sel')?.value, 'EMERGENCY', 'VEHICLE_ARRIVED', 'AMB-' + Math.random().toString(36).slice(2, 7), 1),
    clear: () => {
      const dir = document.getElementById('dir-sel')?.value;
      const q = snap?.queues?.[dir]?.vehicles?.[0];
      if (!q) throw new Error('queue is empty for ' + dir);
      const nextSeq = (seqMap.current[q.vehicle_id] || 1) + 1;
      seqMap.current[q.vehicle_id] = nextSeq;
      return sendEvent(dir, q.vehicle_type, 'VEHICLE_CLEARED', q.vehicle_id, nextSeq);
    },
    manual: () => cmd({ type: 'MANUAL_GREEN_REQUEST', direction: document.getElementById('dir-sel')?.value, duration_s: +document.getElementById('dur-in')?.value || 30, operator_id: document.getElementById('op-in')?.value || 'op-1' }),
    auto: () => cmd({ type: 'RETURN_TO_AUTOMATIC' }),
    reset: () => cmd({ type: 'RESET_FAULT' }),
    ack: () => ack('ACK', { auto_ack: document.getElementById('auto-ack')?.checked }),
    nack: () => ack('NACK'),
    dack: () => ack('DELAYED_ACK', { delay_ms: 2000 }),
    offline: () => ack('OFFLINE'),
    online: () => ack('ONLINE', { auto_ack: document.getElementById('auto-ack')?.checked }),
    stress: async () => {
      const dirs = Object.keys(snap?.queues || {});
      const pick = (i) => dirs[i % dirs.length];
      const res = await Promise.allSettled([
        sendEvent(pick(0), 'TRUCK', 'VEHICLE_ARRIVED', 'V-' + Math.random().toString(36).slice(2, 7), 1),
        sendEvent(pick(1), 'EMERGENCY', 'VEHICLE_ARRIVED', 'AMB-' + Math.random().toString(36).slice(2, 7), 1),
        cmd({ type: 'MANUAL_GREEN_REQUEST', direction: pick(2), duration_s: 20, operator_id: 'op-1' }),
        cmd({ type: 'MANUAL_GREEN_REQUEST', direction: pick(3), duration_s: 20, operator_id: 'op-2' }),
        sendEvent(pick(3), 'FORKLIFT', 'VEHICLE_ARRIVED', 'V-' + Math.random().toString(36).slice(2, 7), 1),
      ]);
      return res.map(r => r.status === 'fulfilled' ? (r.value.status || 'OK') : `REJECTED ${r.reason.message}`);
    },
  };

  const handleAction = useCallback(async (label) => {
    await act(label, actions[label]);
  }, [act, actions]);

  const createJunction = async (e) => {
    e.preventDefault();
    const nid = document.getElementById('nid-in')?.value;
    const nname = document.getElementById('nname-in')?.value;
    await act('create junction', () => apiCall('/junctions', { method: 'POST', body: JSON.stringify({ id: nid, name: nname }) }));
    await loadJunctions();
    setJid(nid);
    document.getElementById('newj-form')?.reset();
    await poll();
    await loadHistory();
  };

  const dirOptions = snap ? Object.keys(snap.queues || {}) : [];

  const phaseLabel = snap ? (snap.phase_remaining_s != null ? snap.phase_remaining_s + 's left' : snap.phase_elapsed_s + 's green') : '';
  const axisLabel = snap ? ((snap.axis || '-') + (snap.next_axis ? ' -> ' + snap.next_axis : '')) : '-';
  const metaLabel = snap ? `scores ${Object.entries(snap.scores || {}).map(([a, v]) => a + '=' + v).join(', ')}${snap.manual ? ` | manual ${snap.manual.operator_id} on ${snap.manual.axis}` : ''}${snap.pending_command ? ` | awaiting ACK ${snap.pending_command.command_id}` : ''}` : '';

  const approaches = snap ? Object.keys(snap.queues).map((d, i) => {
    const tag = { NORTH: 'N', SOUTH: 'S', EAST: 'E', WEST: 'W' };
    const cls = tag[d] || ['N', 'S', 'E', 'W'][i % 4];
    const lights = [['desired', snap.desired_signals[d]], ['actual', snap.actual_signals[d]]].map(([n, v]) => (
      <div key={n} className="lt"><div className={`dot ${v}`} /><span>{n[0].toUpperCase()} {v}</span></div>
    ));
    const chips = snap.queues[d].vehicles.slice(0, 8).map(v => (
      <span key={v.vehicle_id} className={`chip ${v.vehicle_type}`}>{v.vehicle_type.slice(0, 3)} {v.waited_s}s</span>
    ));
    return (
      <div key={d} className={`appr ${cls}`}>
        <b>{d}</b>
        <div className="lights">{lights}</div>
        <div className="q">queue <b>{snap.queues[d].count}</b></div>
        <div className="chips">{chips}</div>
      </div>
    );
  }) : null;

  return (
    <>
      <div id="banner" className={bannerKind ? 'err' : ''} style={{ display: bannerKind ? 'block' : 'none' }}>{bannerMsg}</div>
      <header>
        <h1>Factory Interlock Console</h1>
        <label>Junction <select id="jsel" value={jid || ''} onChange={(e) => { setJid(e.target.value); poll(); loadHistory(); }}>{junctions.map(j => <option key={j.id} value={j.id}>{`${j.id} - ${j.name}`}</option>)}</select></label>
        <form id="newj-form" className="row" onSubmit={createJunction} style={{ margin: 0 }}>
          <input id="nid-in" placeholder="id e.g. B" size="5" required pattern="[A-Za-z0-9_-]{1,32}" />
          <input id="nname-in" placeholder="name" size="12" required />
          <button type="submit" disabled={busy > 0}>Create junction</button>
        </form>
        <span id="conn-status" className="badge">{offline ? 'offline' : 'live'}</span>
        <span id="busy" className="mut">{busy > 0 ? 'working...' : ''}</span>
      </header>
      <main>
        <section className="card">
          <h2>Live intersection</h2>
          <div className="row">
            <span>Mode</span>
            <span id="mode" className={`badge ${snap ? STATUS_MAP[snap.mode] || '' : ''}`}>{snap ? snap.mode : '-'}</span>
            <span>Controller</span>
            <span id="ctl" className={`badge ${snap && snap.controller_status === 'ONLINE' ? 'm-AUTOMATIC' : 'm-DEGRADED'}`}>{snap ? snap.controller_status : '-'}</span>
            <span id="fault" className="mut">{snap?.fault ? `fault: ${snap.fault}` : ''}</span>
          </div>
          <div className="xing" id="xing">
            {approaches}
            <div className="core">
              <b>{snap ? snap.phase : '-'}</b>
              <span className="q">{phaseLabel}</span>
              <span className="q">axis {axisLabel}</span>
            </div>
          </div>
          <div id="meta" className="q" style={{ marginTop: 8 }}>
            {metaLabel}
          </div>
        </section>
        <section className="card">
          <h2>Operator and simulation</h2>
          <div className="row">
            <select id="dir-sel">{dirOptions.map(d => <option key={d} value={d}>{d}</option>)}</select>
            <select id="vt-sel">
              <option>EMPLOYEE_VEHICLE</option><option>FORKLIFT</option><option>TRUCK</option><option>EMERGENCY</option>
            </select>
            <button data-a="arrive" className="pri" disabled={busy > 0} onClick={() => handleAction('arrive')}>Vehicle arrives</button>
            <button data-a="clear" disabled={busy > 0} onClick={() => handleAction('clear')}>Clear next in queue</button>
            <button data-a="emergency" className="bad" disabled={busy > 0} onClick={() => handleAction('emergency')}>Emergency arrives</button>
          </div>
          <div className="row">
            <span className="mut">Manual</span>
            <input id="dur-in" type="number" value="30" min="1" max="300" style={{ width: 70 }} />
            <input id="op-in" value="op-1" size="6" />
            <button data-a="manual" className="warn" disabled={busy > 0} onClick={() => handleAction('manual')}>Manual green for direction</button>
            <button data-a="auto" disabled={busy > 0} onClick={() => handleAction('auto')}>Return to automatic</button>
            <button data-a="reset" disabled={busy > 0} onClick={() => handleAction('reset')}>Reset fault</button>
          </div>
          <div className="row">
            <span className="mut">Controller</span>
            <button data-a="ack" disabled={busy > 0} onClick={() => handleAction('ack')}>ACK</button>
            <button data-a="nack" className="bad" disabled={busy > 0} onClick={() => handleAction('nack')}>NACK</button>
            <button data-a="dack" disabled={busy > 0} onClick={() => handleAction('dack')}>Delayed ACK 2s</button>
            <button data-a="offline" className="bad" disabled={busy > 0} onClick={() => handleAction('offline')}>OFFLINE</button>
            <button data-a="online" disabled={busy > 0} onClick={() => handleAction('online')}>ONLINE</button>
            <label className="mut"><input id="auto-ack" type="checkbox" checked /> auto-ACK</label>
          </div>
          <div className="row">
            <button data-a="stress" className="pri" disabled={busy > 0} onClick={() => handleAction('stress')}>Concurrent Stress Test</button>
            <span className="mut">Truck + Emergency + 2 manual overrides + Forklift, fired at once</span>
          </div>
          <div id="result" className="mut"></div>
        </section>
        <section className="card full">
          <h2>Audit history</h2>
          <div className="row">
            <select id="ftype" value={fType} onChange={(e) => setFType(e.target.value)}>
              <option value="">all event types</option>
              {EVENT_TYPES.map(t => <option key={t} value={t}>{t}</option>)}
            </select>
            <select id="fdir" value={fDir} onChange={(e) => setFDir(e.target.value)}>
              <option value="">all directions</option>
              {dirOptions.map(d => <option key={d} value={d}>{d}</option>)}
            </select>
            <select id="fmode" value={fMode} onChange={(e) => setFMode(e.target.value)}>
              <option value="">all modes</option><option>AUTOMATIC</option><option>MANUAL</option><option>EMERGENCY</option><option>DEGRADED</option>
            </select>
            <button onClick={loadHistory} disabled={busy > 0}>Refresh</button>
          </div>
          <div className="scroll">
            <table>
              <thead><tr><th>#</th><th>Time</th><th>Type</th><th>Dir</th><th>Mode</th><th>Details</th></tr></thead>
              <tbody id="hist">
                {history.map(r => (
                  <tr key={r.id}>
                    <td>{r.id}</td>
                    <td>{new Date(r.ts * 1000).toLocaleTimeString()}</td>
                    <td>{r.type}</td>
                    <td>{r.direction || ''}</td>
                    <td>{r.mode || ''}</td>
                    <td><code>{JSON.stringify(r.payload || {}).slice(0, 160)}</code></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </main>
    </>
  );
}
