"""UI2-SCH: shared gateway-side scheduler for report and dq_rule assets.

One daemon thread ('ui-scheduler', started lazily by ``ensure_started``)
calls ``tick`` every ``tick_s`` seconds until ``close``. Each tick re-reads
the ``report`` and ``dq_rule`` assets (trusted list), picks due jobs with
``ui_schedule.due_jobs`` and runs each one:

* in its own ``contextvars.copy_context()`` and with a fresh SQL session
  state, holding the caller's ``lock`` for that one job only;
* as the asset owner (``ui_runas.run_as``; refused owners never claim);
* after an optimistic claim: ``asset_put(..., expected_version=)`` writes
  ``last_run``/``run_seq``; a version conflict means another instance (or a
  user edit) won, and the job does not run (at-most-once).

Reports run only one read-only SELECT (same checks as ``asset_run``) under a
per-job ``timeout_s``; results are private ``report_result`` assets pruned to
the report's ``retain``. A bound identity after a job is a bug: the
scheduler logs it and stops (fail-stop).
"""

import contextvars
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import ui_reports
import ui_schedule
from services.data_plane.optional.security.context import (
    bind_principal, current_principal)
from ui_runas import RunAsRefused, run_as

logger = logging.getLogger(__name__)

TICK_S = 30
MAX_JOBS_PER_TICK = 50
JOB_DEADLINE_S = 5.0  # D3: bounds the gateway stall under _engine_lock
_RUN_KEYS = ('last_run', 'run_seq')



def _cap_report_sql(sql: str, plan: Dict[str, Any]) -> str:
    """UI2-SCH-F1a: bound the rows a scheduled SELECT returns.

    Appends ``LIMIT ROW_CAP+1`` when the statement has no LIMIT and no
    OFFSET, so ``build_result`` can still flag truncation. A user LIMIT is
    left as written. This bounds the result copies only, not the scan
    (pushdown is UI2-SCH-F1b).
    """
    if plan.get('limit') is not None or plan.get('offset') is not None:
        return sql
    body = sql[:_sql_code_end(sql)]
    capped = f"{body}\nLIMIT {ui_reports.ROW_CAP + 1}"
    try:
        from services.data_plane.optional.query.sql_parser import SQLParser
        cp = SQLParser().parse(capped)
        ok = (isinstance(cp, dict) and cp.get('type') == 'SELECT'
              and cp.get('limit') == ui_reports.ROW_CAP + 1
              and cp.get('offset') is None and cp.get('table') == plan.get('table'))
    except Exception:  # noqa: BLE001
        ok = False
    if not ok:
        raise ValueError("scheduled report: query could not be row-capped")
    return capped


def _sql_code_end(sql: str) -> int:
    """Index just past the last code character of ``sql``.

    Skips '...' literals ('' escapes), "..." identifiers, ``-- ...`` line
    comments and ``/* ... */`` comments; trailing whitespace and ``;`` are
    not code. UI2-SCH-F1a round 3: token-aware, so a ``--`` inside a literal
    is never taken for a comment (round 2 stripped text and failed open).
    """
    n = len(sql)
    i = 0
    end = 0
    while i < n:
        ch = sql[i]
        if ch in ("'", '"'):
            q = ch
            i += 1
            while i < n:
                if sql[i] == q:
                    if i + 1 < n and sql[i + 1] == q:
                        i += 2
                        continue
                    break
                i += 1
            i += 1
            end = min(i, n)
        elif sql.startswith('--', i):
            nl = sql.find('\n', i)
            i = n if nl < 0 else nl + 1
        elif sql.startswith('/*', i):
            close = sql.find('*/', i + 2)
            i = n if close < 0 else close + 2
        elif ch.isspace() or ch == ';':
            i += 1
        else:
            i += 1
            end = i
    return end


class _Skip(Exception):
    """The claim lost (version conflict or no longer due)."""


class Scheduler:
    """Tick-driven runner of scheduled report and dq_rule assets."""

    def __init__(self, db_getter: Callable[[], Any], lock: Any, *,
                 clock: Callable[[], float] = time.time, tick_s: float = TICK_S,
                 instance_id: Optional[str] = None) -> None:
        """``db_getter`` returns the engine (or None); ``lock`` serialises jobs."""
        self._db_getter = db_getter
        self._lock = lock
        self._clock = clock
        self._tick_s = tick_s
        self.instance_id = instance_id
        self._stop = threading.Event()
        self._start_lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self.stopped_reason: Optional[str] = None

    # -- lifecycle ---------------------------------------------------------

    def ensure_started(self) -> None:
        """Start the daemon thread once (no-op if running or closed)."""
        with self._start_lock:
            if self._thread is not None or self._stop.is_set():
                return
            self._thread = threading.Thread(target=self._loop, name='ui-scheduler',
                                            daemon=True)
            self._thread.start()

    def close(self, timeout: float = 5.0) -> None:
        """Stop the thread and join it; later ``tick`` calls do nothing."""
        self._stop.set()
        t = self._thread
        if t is not None and t is not threading.current_thread():
            t.join(timeout)

    @property
    def running(self) -> bool:
        """True while the tick thread is alive."""
        return self._thread is not None and self._thread.is_alive()

    def _loop(self) -> None:
        while not self._stop.wait(self._tick_s):
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - keep ticking
                logger.exception("ui-scheduler tick failed")

    def _fail_stop(self, why: str) -> None:
        logger.critical("ui-scheduler fail-stop: %s", why)
        self.stopped_reason = why
        self._stop.set()

    # -- tick ----------------------------------------------------------------

    def tick(self) -> Dict[str, int]:
        """Run every due job once.

        Returns:
            ``{ran, skipped_cas, refused, errors}`` counts for this tick.
        """
        stats = {'ran': 0, 'skipped_cas': 0, 'refused': 0, 'errors': 0}
        if self._stop.is_set():
            return stats
        db = self._db_getter()
        if db is None:
            return stats
        now = float(self._clock())
        try:
            jobs = contextvars.copy_context().run(self._list_jobs, db, stats)
            due = ui_schedule.due_jobs(jobs, now, MAX_JOBS_PER_TICK) if jobs else []
        except Exception:  # noqa: BLE001
            logger.exception("ui-scheduler: listing jobs failed")
            stats['errors'] += 1
            return stats
        for job in due:
            if self._stop.is_set():
                break
            outcome = 'errors'
            try:
                with self._lock:
                    outcome = contextvars.copy_context().run(self._run_job, db, job, now)
            except Exception as exc:  # noqa: BLE001 - per-job isolation
                logger.warning("ui-scheduler job %s failed: %s", job['id'], type(exc).__name__)
            stats[outcome] += 1
            if current_principal() is not None:
                self._fail_stop("identity leaked into the scheduler context")
                break
        return stats

    def _list_jobs(self, db: Any, stats: Dict[str, int]) -> List[Dict[str, Any]]:
        jobs: List[Dict[str, Any]] = []
        with bind_principal(None):
            assets = (db.asset_list(kind='report', include_body=True)
                      + db.asset_list(kind='dq_rule', include_body=True))
        for a in assets:
            sched = self._schedule_of(a)
            if sched is None:
                continue
            body = a.get('body') or {}
            last = body.get('last_run')
            if isinstance(last, bool) or not isinstance(last, (int, float)) or last < 0:
                last = None
            jobs.append({'id': a['id'], 'kind': a['kind'], 'owner': a['owner'],
                         'version': a['version'], 'schedule': sched, 'last_run': last})
        return jobs

    @staticmethod
    def _schedule_of(asset: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Validated schedule of an asset, or None (not scheduled / invalid)."""
        body = asset.get('body')
        if not isinstance(body, dict):
            return None
        try:
            if asset.get('kind') == 'report':
                return ui_reports.validate_schedule(body.get('schedule'))
            s = body.get('schedule_s', 0)
            if isinstance(s, bool) or not isinstance(s, int) or s == 0:
                return None
            return ui_reports.validate_schedule({'interval_s': s})
        except ValueError:
            return None

    # -- one job -------------------------------------------------------------

    def _run_job(self, db: Any, job: Dict[str, Any], now: float) -> str:
        """Run inside a copied context; returns the stats key for the outcome."""
        from engine import sql_txn
        if current_principal() is not None:
            raise RuntimeError("ui-scheduler: job started with a bound principal")
        deadline = time.monotonic() + JOB_DEADLINE_S
        try:
            with sql_txn.bind(db, sql_txn.new_state()):
                try:
                    with run_as(db, job['owner']):
                        try:
                            asset = self._claim(db, job, now)
                        except _Skip:
                            return 'skipped_cas'
                        if job['kind'] == 'report':
                            self._run_report(db, asset, now, deadline)
                        else:
                            self._run_dq(db, asset, now)
                except RunAsRefused as exc:
                    logger.warning("ui-scheduler: job %s refused (%s)", job['id'], exc.reason)
                    return 'refused'
        finally:
            if current_principal() is not None:
                self._fail_stop("identity still bound after a job")
        return 'ran'

    def _claim(self, db: Any, job: Dict[str, Any], now: float) -> Dict[str, Any]:
        from engine.database_engine import AssetVersionConflict
        cur = db.asset_get(job['id'])
        if cur.get('version') != job['version']:
            raise _Skip()
        sched = self._schedule_of(cur)
        if sched is None or not ui_schedule.due_jobs(
                [{'id': cur['id'], 'schedule': sched,
                  'last_run': job['last_run']}], now, 1):
            raise _Skip()
        body = dict(cur['body'])
        seq = body.get('run_seq')
        seq = seq if type(seq) is int and seq >= 0 else 0
        body['last_run'] = now
        body['run_seq'] = seq + 1
        try:
            return db.asset_put(cur['kind'], cur['name'], body,
                                visibility=cur['visibility'], roles=cur['roles'] or None,
                                asset_id=cur['id'], expected_version=cur['version'])
        except AssetVersionConflict:
            raise _Skip() from None

    def _run_report(self, db: Any, report: Dict[str, Any], now: float,
                    deadline: float) -> None:
        from engine.database_engine import DatabaseEngine
        from services.data_plane.optional.query.sql_parser import SQLParser
        from services.data_plane.optional.query.sql_service import SQLQueryService
        body = {k: v for k, v in report['body'].items() if k not in _RUN_KEYS}
        spec = ui_reports.validate_report(body)
        q = db.asset_get(spec['query_asset_id'])
        if q.get('kind') != 'query':
            raise ValueError("report source is not a query asset")
        sql = q['body'].get('sql')
        refuse = ValueError("scheduled report: only a single read-only SELECT may run")
        if not isinstance(sql, str) or SQLQueryService._statement_count(sql) != 1:
            raise refuse
        try:
            plan = SQLParser().parse(sql)
        except Exception:  # noqa: BLE001
            raise refuse from None
        if not isinstance(plan, dict) or plan.get('type') != 'SELECT' \
                or plan.get('returning') is not None \
                or DatabaseEngine._asset_has_returning(sql):
            raise refuse
        params = q['body'].get('params')
        if params is not None and not isinstance(params, (list, tuple)):
            raise ValueError("params must be a list")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("scheduled report: deadline passed before execution")
        sql = _cap_report_sql(sql, plan)
        res = db.execute_sql(sql, list(params) if params is not None else None,
                             timeout_s=remaining)
        rows = list(res) if isinstance(res, list) else []
        cols: List[str] = []
        for r in rows[:ui_reports.ROW_CAP + 1]:
            if isinstance(r, dict):
                for k in r:
                    if k not in cols:
                        cols.append(k)
        tables = [plan.get('table')] + [j.get('table') for j in plan.get('joins') or []]
        result = ui_reports.build_result(cols, rows, runner=report['owner'],
                                         source_tables=[t for t in tables if t],
                                         report_id=report['id'], fmt=spec['format'], at=now)
        seq = report['body'].get('run_seq', 0)
        db.asset_put('report_result', f"result {report['id']} #{seq}", result)
        self._prune_results(db, report['id'], report['owner'], spec['retain'])

    @staticmethod
    def _prune_results(db: Any, report_id: str, owner: str, retain: int) -> None:
        mine = [a for a in db.asset_list(kind='report_result', include_body=True)
                if a.get('owner') == owner and isinstance(a.get('body'), dict)
                and a['body'].get('report_id') == report_id]

        def key(a: Dict[str, Any]) -> Tuple[Any, ...]:
            at = a['body'].get('at')
            return (at if isinstance(at, (int, float)) else 0, a.get('created') or '', a['id'])
        mine.sort(key=key)
        for a in mine[:max(len(mine) - retain, 0)]:
            db.asset_delete(a['id'], a['version'])

    def _run_dq(self, db: Any, rule_asset: Dict[str, Any], now: float) -> None:
        import json
        import ui_quality
        rule = rule_asset['body'].get('rule')
        if not isinstance(rule, dict):
            raise ValueError("dq_rule has no rule")
        table = rule.get('table')
        cols = db.security_visible_columns_for(table) if isinstance(table, str) else None
        schema = db.get_schema(table) if cols is not None else None
        if schema is None:
            raise ValueError("dq_rule table not visible to its owner")
        norm = ui_quality.validate_rule(rule, {table: {c: schema[c] for c in cols
                                                       if c in schema}})
        aid, owner = rule_asset['id'], rule_asset['owner']
        res = ui_quality.run_rule(norm, db, rule_id=aid, runner=owner, now=now)
        res = {k: res.get(k) for k in ui_quality.RESULT_KEYS}
        res['rows'] = []
        res = json.loads(json.dumps(res, default=str))
        hist = [a for a in db.asset_list(kind='dq_result', include_body=True)
                if a.get('owner') == owner and isinstance(a.get('body'), dict)
                and a['body'].get('rule_id') == aid]
        if hist:
            h = hist[0]
            results = ui_quality.prune_results(list(h['body'].get('results') or []) + [res])
            db.asset_put('dq_result', h['name'], {'rule_id': aid, 'results': results},
                         asset_id=h['id'], expected_version=h['version'])
        else:
            db.asset_put('dq_result', f"results {aid}", {'rule_id': aid, 'results': [res]})
