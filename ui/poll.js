// Shared poller (WEB_UI_V2.md section 7): fetch-based polling, default 5 s,
// paused while the tab is hidden, exponential backoff on error (cap 60 s),
// stops on 401/403 (and any other status listed in stopOn), single-flight,
// optional `since` cursor, and stops when the login generation changes
// (logout / re-login, see state.js). Clock, document and fetch are injectable.
import { sessionGeneration } from './state.js';

export const DEFAULT_INTERVAL_MS = 5000;
export const MAX_BACKOFF_MS = 60000;

/** Backoff delay after `failures` consecutive errors: interval * 2^failures, capped. */
export function backoffDelay(intervalMs, failures, maxMs = MAX_BACKOFF_MS) {
  const n = Math.max(0, Math.min(30, failures | 0));
  return Math.min(maxMs, intervalMs * Math.pow(2, n));
}

/**
 * Create a poller. opts:
 *  fetch(since) -> Promise<data>  (required; throws ApiError-like {status} on failure)
 *  onData(data, since), onError(err, delayMs), onStop(reason)
 *  cursor(data, since) -> next since (default: data.next when present, else since)
 *  since: initial cursor (default null); intervalMs; maxBackoffMs; stopOn: statuses that stop (default [401, 403])
 *  clock: {setTimeout, clearTimeout}; doc: {hidden, addEventListener, removeEventListener}
 *  generation: () => login generation (default state.js sessionGeneration)
 *  alive: () => bool (e.g. the view is still mounted); false stops with reason 'detached'
 * Returns {start, stop, pollNow, status}.
 */
export function createPoller(opts) {
  const o = opts || {};
  if (typeof o.fetch !== 'function') throw new Error('poll: fetch is required');
  const intervalMs = o.intervalMs > 0 ? o.intervalMs : DEFAULT_INTERVAL_MS;
  const maxMs = o.maxBackoffMs > 0 ? o.maxBackoffMs : MAX_BACKOFF_MS;
  const stopOn = new Set(Array.isArray(o.stopOn) ? o.stopOn : [401, 403]);
  const clock = o.clock || { setTimeout: (f, ms) => setTimeout(f, ms), clearTimeout: (t) => clearTimeout(t) };
  const doc = o.doc !== undefined ? o.doc : (typeof document !== 'undefined' ? document : null);
  const generation = typeof o.generation === 'function' ? o.generation : sessionGeneration;
  const alive = typeof o.alive === 'function' ? o.alive : () => true;
  const cursor = typeof o.cursor === 'function' ? o.cursor
    : (data, since) => (data && data.next !== undefined && data.next !== null ? data.next : since);

  let since = o.since !== undefined ? o.since : null;
  let gen = null;
  let timer = null;
  let started = false;
  let stopped = false;
  let paused = false;
  let inFlight = false;
  let failures = 0;
  let nextDelay = null;
  let stopReason = null;

  const isHidden = () => !!(doc && doc.hidden);
  const clearTimer = () => { if (timer !== null) { clock.clearTimeout(timer); timer = null; } };
  const schedule = (ms) => {
    clearTimer();
    nextDelay = ms;
    if (!stopped) timer = clock.setTimeout(() => { timer = null; tick(); }, ms);
  };

  function onVisibility() {
    if (stopped) return;
    if (isHidden()) { clearTimer(); paused = true; return; }
    if (paused) { paused = false; tick(); }
  }

  function stop(reason = 'stopped') {
    if (stopped) return;
    stopped = true;
    stopReason = reason;
    clearTimer();
    if (doc && typeof doc.removeEventListener === 'function') doc.removeEventListener('visibilitychange', onVisibility);
    if (typeof o.onStop === 'function') { try { o.onStop(reason); } catch (_) { /* ignore */ } }
  }

  const sessionOk = () => generation() === gen;

  async function tick() {
    if (stopped) return;
    if (!sessionOk()) { stop('session'); return; }
    if (!alive()) { stop('detached'); return; }
    if (isHidden()) { clearTimer(); paused = true; return; }
    if (inFlight) return; // single-flight: the running request schedules the next one
    clearTimer();
    inFlight = true;
    let data;
    let err = null;
    try { data = await o.fetch(since); } catch (e) { err = e || new Error('poll failed'); }
    inFlight = false;
    if (stopped) return;
    if (!sessionOk()) { stop('session'); return; }
    if (err) {
      const status = err && typeof err.status === 'number' ? err.status : 0;
      if (stopOn.has(status)) {
        if (typeof o.onError === 'function') { try { o.onError(err, null); } catch (_) { /* ignore */ } }
        stop(status === 401 || status === 403 ? 'auth' : 'status_' + status);
        return;
      }
      failures += 1;
      const d = backoffDelay(intervalMs, failures, maxMs);
      if (typeof o.onError === 'function') { try { o.onError(err, d); } catch (_) { /* ignore */ } }
      schedule(d);
      return;
    }
    failures = 0;
    const prev = since;
    since = cursor(data, prev);
    if (typeof o.onData === 'function') { try { o.onData(data, prev); } catch (_) { /* a render bug must not kill polling */ } }
    if (!stopped) schedule(intervalMs);
  }

  return {
    /** Begin polling now (captures the current login generation). */
    start() {
      if (started || stopped) return;
      started = true;
      gen = generation();
      if (doc && typeof doc.addEventListener === 'function') doc.addEventListener('visibilitychange', onVisibility);
      tick();
    },
    stop,
    /** Poll immediately unless a request is already in flight. */
    pollNow() { if (started && !stopped && !inFlight) tick(); },
    /** Snapshot for tests and UI. */
    status() { return { since, failures, stopped, stopReason, paused, inFlight, nextDelay }; },
  };
}
