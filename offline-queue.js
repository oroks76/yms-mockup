/*
 * Yard-truck tablet offline queue (starter).
 *
 * - Every driver action is written to IndexedDB first (local-first), then sent.
 * - Each event gets a UUID client_event_id generated on the tablet; the server
 *   stores it in sync_event and ignores replays (idempotent).
 * - device_seq orders events from this tablet; the server applies a batch in
 *   device_seq order.
 * - On reconnect (online event) or every 15 s, pending events are posted to
 *   POST /sync/events. Rejected events (e.g. move reassigned by supervisor)
 *   are surfaced to the driver; the server snapshot replaces local state.
 */
const DB_NAME = 'yms-tablet';
const STORE = 'outbox';

function openDb() {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      const s = db.createObjectStore(STORE, { keyPath: 'client_event_id' });
      s.createIndex('status', 'status');
      db.createObjectStore('state', { keyPath: 'key' });   // cached assignments, yard map, seq
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

function tx(db, store, mode, fn) {
  return new Promise((resolve, reject) => {
    const t = db.transaction(store, mode);
    const res = fn(t.objectStore(store));
    t.oncomplete = () => resolve(res && res.result !== undefined ? res.result : res);
    t.onerror = () => reject(t.error);
  });
}

export class OfflineQueue {
  constructor({ baseUrl = '', deviceId, driverId }) {
    this.baseUrl = baseUrl;
    this.deviceId = deviceId;
    this.driverId = driverId;
    this.syncing = false;
  }

  async init() {
    this.db = await openDb();
    window.addEventListener('online', () => this.flush());
    setInterval(() => this.flush(), 15000);
    return this;
  }

  async nextSeq() {
    const cur = await tx(this.db, 'state', 'readonly', s => s.get('device_seq'));
    const seq = ((cur && cur.value) || 0) + 1;
    await tx(this.db, 'state', 'readwrite', s => s.put({ key: 'device_seq', value: seq }));
    return seq;
  }

  /** Record an action locally. Returns immediately, even with no signal. */
  async enqueue(eventType, payload) {
    const ev = {
      client_event_id: crypto.randomUUID(),
      device_seq: await this.nextSeq(),
      driver_id: this.driverId,
      event_type: eventType,           // move.accept | move.start | move.complete | move.reject | location.update | reefer.check
      occurred_at: new Date().toISOString(),
      payload,
      status: 'pending',
      attempts: 0,
    };
    await tx(this.db, STORE, 'readwrite', s => s.put(ev));
    this.applyLocally(ev);             // optimistic UI update
    this.flush();
    return ev.client_event_id;
  }

  async pending() {
    const all = await tx(this.db, STORE, 'readonly', s => s.getAll());
    return all.filter(e => e.status === 'pending').sort((a, b) => a.device_seq - b.device_seq);
  }

  async flush() {
    if (this.syncing || !navigator.onLine) return;
    const events = await this.pending();
    if (!events.length) return;
    this.syncing = true;
    try {
      const resp = await fetch(this.baseUrl + '/sync/events', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ device_id: this.deviceId, events }),
      });
      if (!resp.ok) throw new Error('sync failed ' + resp.status);
      const body = await resp.json();
      for (const r of body.results) {
        // applied, duplicate, conflict_resolved and rejected are all final:
        // the server has recorded the event, so it leaves the outbox.
        await tx(this.db, STORE, 'readwrite', s => s.delete(r.client_event_id));
        if (r.result === 'rejected') this.notifyDriver(r);
      }
      if (body.driver_snapshot) {
        // server authority: replace cached assignments with the server view
        await tx(this.db, 'state', 'readwrite', s => s.put({ key: 'driver_snapshot', value: body.driver_snapshot }));
        this.render(body.driver_snapshot);
      }
    } catch (e) {
      // keep pending; retry on next online event / timer
    } finally {
      this.syncing = false;
    }
  }

  applyLocally(ev) { /* update local view; mark as "pending sync" */ }
  render(snapshot) { /* draw my_moves + queue from server snapshot */ }
  notifyDriver(r) { /* e.g. "Move was reassigned by supervisor" banner */ }
}
