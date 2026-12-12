"""Pure scheduling helpers for the gateway-side scheduler (UI2-2f / UI2-SCH).

No I/O, no threads, no clock reads: every function takes ``now`` explicitly.
Schedule grammar and validation are REUSED from ``ui_reports.validate_schedule``
(``{"interval_s": 300..30 days} | {"daily": "HH:MM"} | "every Ns" |
"daily HH:MM"``); this module never re-parses schedules itself.

Times are POSIX epoch seconds (int or float, finite, >= 0).

Daily schedules are evaluated in UTC (the design names no other zone), so
DST never applies: every day is exactly 86400 s. ``tz`` exists only to make
that explicit; any value other than ``"UTC"`` / ``datetime.timezone.utc``
raises ValueError.

No catch-up storms: when several slots were missed, ``next_run`` returns a
single run due at ``now`` and reports how many slots were skipped in
``missed``. A ``last_run`` in the future (clock skew) is clamped to ``now``.
"""

import math
import random
from datetime import timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional

from ui_reports import validate_schedule

DAY_S = 86400
UTC = timezone.utc
MAX_BATCH = 10000
MAX_ATTEMPT_EXP = 62


def _check_time(v: Any, name: str) -> float:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ValueError(f"{name} must be epoch seconds (number)")
    if not math.isfinite(v) or v < 0:
        raise ValueError(f"{name} must be a finite, non-negative number")
    return v


def _check_tz(tz: Any) -> None:
    if tz is UTC or tz == "UTC":
        return
    raise ValueError("only UTC schedules are supported")


def _daily_offset(hhmm: str) -> int:
    hh, mm = hhmm.split(":")
    return int(hh) * 3600 + int(mm) * 60


def next_run(schedule: Any, last_run: Optional[float], now: float,
             tz: Any = UTC) -> Dict[str, Any]:
    """Return ``{"next_run": epoch_s, "missed": int}`` for a schedule.

    Interval: due at ``last_run + interval_s``; ``last_run=None`` is due now.
    Daily: the first HH:MM UTC slot strictly after ``last_run``;
    ``last_run=None`` gives the first slot at or after ``now``.
    If the due time is <= now, the job is due at ``now`` and ``missed`` is
    the number of further elapsed slots that are skipped (never replayed).

    Raises:
        ValueError: invalid schedule, time or tz.
    """
    _check_tz(tz)
    sched = validate_schedule(schedule)
    now = _check_time(now, "now")
    if last_run is not None:
        last_run = min(_check_time(last_run, "last_run"), now)
    if "interval_s" in sched:
        step = sched["interval_s"]
        if last_run is None:
            return {"next_run": now, "missed": 0}
        due = last_run + step
        if due > now:
            return {"next_run": due, "missed": 0}
        elapsed = int((now - last_run) // step)
        return {"next_run": now, "missed": max(elapsed - 1, 0)}
    off = _daily_offset(sched["daily"])
    if last_run is None:
        slot = now - (now % DAY_S) + off
        if slot < now:
            slot += DAY_S
        return {"next_run": slot, "missed": 0}
    slot = last_run - (last_run % DAY_S) + off
    if slot <= last_run:
        slot += DAY_S
    if slot > now:
        return {"next_run": slot, "missed": 0}
    elapsed = int((now - slot) // DAY_S) + 1
    return {"next_run": now, "missed": elapsed - 1}


def due_jobs(jobs: Iterable[Mapping[str, Any]], now: float,
             max_batch: int) -> List[Dict[str, Any]]:
    """Return jobs due at ``now``, ordered by (due time, id), capped.

    Each job is a mapping with ``id`` (non-empty str, unique), ``schedule``
    and optional ``last_run``. Each result is a copy of the job plus
    ``due_at`` and ``missed``.

    Raises:
        ValueError: invalid job, duplicate id, schedule, time or max_batch.
    """
    if type(max_batch) is not int or not 1 <= max_batch <= MAX_BATCH:
        raise ValueError(f"max_batch must be an integer in 1..{MAX_BATCH}")
    now = _check_time(now, "now")
    if isinstance(jobs, (str, bytes, Mapping)):
        raise ValueError("jobs must be a list of job objects")
    try:
        items = list(jobs)
    except TypeError:
        raise ValueError("jobs must be a list of job objects") from None
    seen = set()
    due: List[Dict[str, Any]] = []
    for job in items:
        if not isinstance(job, Mapping):
            raise ValueError("each job must be an object")
        jid = job.get("id")
        if not isinstance(jid, str) or not jid:
            raise ValueError("job id must be a non-empty string")
        if jid in seen:
            raise ValueError(f"duplicate job id {jid!r}")
        seen.add(jid)
        if "schedule" not in job:
            raise ValueError("job schedule is required")
        nr = next_run(job["schedule"], job.get("last_run"), now)
        if nr["next_run"] <= now:
            # Due time of the earliest missed slot keeps long-overdue jobs first.
            due_at = _first_due(job["schedule"], job.get("last_run"), now)
            out = dict(job)
            out["due_at"] = due_at
            out["missed"] = nr["missed"]
            due.append(out)
    due.sort(key=lambda j: (j["due_at"], j["id"]))
    return due[:max_batch]


def _first_due(schedule: Any, last_run: Optional[float], now: float) -> float:
    sched = validate_schedule(schedule)
    if last_run is None:
        return now
    last_run = min(last_run, now)
    if "interval_s" in sched:
        return last_run + sched["interval_s"]
    off = _daily_offset(sched["daily"])
    slot = last_run - (last_run % DAY_S) + off
    if slot <= last_run:
        slot += DAY_S
    return slot


def backoff(attempt: int, base_s: float, cap_s: float,
            seed: Optional[int] = None) -> float:
    """Exponential retry delay ``min(cap_s, base_s * 2**attempt)``.

    Jitter is applied only when ``seed`` is given (deterministic): the delay
    is scaled into ``[delay/2, delay]`` using ``random.Random(seed)``.

    Raises:
        ValueError: attempt not an int >= 0, base/cap not positive finite,
            base > cap, or seed not an int.
    """
    if type(attempt) is not int or attempt < 0:
        raise ValueError("attempt must be an integer >= 0")
    for name, v in (("base_s", base_s), ("cap_s", cap_s)):
        if isinstance(v, bool) or not isinstance(v, (int, float)) \
                or not math.isfinite(v) or v <= 0:
            raise ValueError(f"{name} must be a positive finite number")
    if base_s > cap_s:
        raise ValueError("base_s must be <= cap_s")
    exp = min(attempt, MAX_ATTEMPT_EXP)
    delay = min(float(cap_s), float(base_s) * (2.0 ** exp))
    if seed is None:
        return delay
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    r = random.Random(seed).random()
    return delay * (0.5 + 0.5 * r)
