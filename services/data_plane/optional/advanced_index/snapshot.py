"""
Versioned snapshot helpers for advanced indexes (GiST, GIN, BRIN).

Snapshots are JSON documents ``{"format": ..., "version": N, "kind": ...,
"checksum": sha256, "body": {...}}``. Values are type-tagged so mixed-type
BRIN bounds and non-string GIN elements survive the round trip exactly.
Writes are atomic (tmp file + fsync + rename + directory fsync).

The SHA-256 checksum detects accidental corruption (torn writes, bit rot,
truncation) only. It is unkeyed, so it does NOT detect deliberate tampering:
anyone who can write the file can recompute it. Protect snapshot files with
filesystem permissions. ``load_or_rebuild`` never raises on a bad snapshot
(including RecursionError/MemoryError from pathological input); it rebuilds.
"""

import base64
import datetime
import hashlib
import json
import math
import os
from typing import Any, Callable, Dict, Optional, TypeVar

SNAPSHOT_FORMAT = "advanced_index_snapshot"
SNAPSHOT_VERSION = 1

T = TypeVar("T")


class SnapshotError(ValueError):
    """Raised when a snapshot is corrupt, of the wrong kind or an old version."""


def encode_value(value: Any) -> Any:
    """Encode a Python value as type-tagged JSON.

    Raises:
        SnapshotError: if the value's type cannot be snapshotted.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return {"b": value}
    if isinstance(value, int):
        return {"i": str(value)}
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return {"f": repr(value)}
        return {"f": value}
    if isinstance(value, str):
        return {"s": value}
    if isinstance(value, bytes):
        return {"y": base64.b64encode(value).decode("ascii")}
    if isinstance(value, tuple):
        return {"t": [encode_value(v) for v in value]}
    if isinstance(value, list):
        return {"l": [encode_value(v) for v in value]}
    if isinstance(value, frozenset):
        return {"z": [encode_value(v) for v in value]}
    if isinstance(value, datetime.datetime):
        return {"dt": value.isoformat()}
    if isinstance(value, datetime.date):
        return {"d": value.isoformat()}
    if isinstance(value, datetime.time):
        return {"tm": value.isoformat()}
    raise SnapshotError(f"Cannot snapshot value of type {type(value).__name__}")


def decode_value(data: Any) -> Any:
    """Inverse of :func:`encode_value`."""
    if data is None:
        return None
    if not isinstance(data, dict) or len(data) != 1:
        raise SnapshotError(f"Malformed encoded value: {data!r}")
    (tag, v), = data.items()
    if tag == "b":
        return bool(v)
    if tag == "i":
        return int(v)
    if tag == "f":
        return float(v)
    if tag == "s":
        return str(v)
    if tag == "y":
        return base64.b64decode(v)
    if tag == "t":
        return tuple(decode_value(x) for x in v)
    if tag == "l":
        return [decode_value(x) for x in v]
    if tag == "z":
        return frozenset(decode_value(x) for x in v)
    if tag == "dt":
        return datetime.datetime.fromisoformat(v)
    if tag == "d":
        return datetime.date.fromisoformat(v)
    if tag == "tm":
        return datetime.time.fromisoformat(v)
    raise SnapshotError(f"Unknown value tag {tag!r}")


def _checksum(body: Dict[str, Any]) -> str:
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def wrap(kind: str, body: Dict[str, Any]) -> Dict[str, Any]:
    """Wrap a snapshot body in a versioned, checksummed envelope."""
    return {"format": SNAPSHOT_FORMAT, "version": SNAPSHOT_VERSION,
            "kind": kind, "checksum": _checksum(body), "body": body}


def unwrap(data: Any, kinds: tuple) -> Dict[str, Any]:
    """Validate an envelope and return its body.

    Raises:
        SnapshotError: wrong format/kind, other version, or bad checksum.
    """
    if not isinstance(data, dict) or data.get("format") != SNAPSHOT_FORMAT:
        raise SnapshotError("Not an advanced-index snapshot")
    if data.get("version") != SNAPSHOT_VERSION:
        raise SnapshotError(
            f"Unsupported snapshot version {data.get('version')!r}")
    if data.get("kind") not in kinds:
        raise SnapshotError(
            f"Snapshot kind {data.get('kind')!r} does not match {kinds}")
    body = data.get("body")
    if not isinstance(body, dict) or data.get("checksum") != _checksum(body):
        raise SnapshotError("Snapshot checksum mismatch")
    return body


def write_atomic(path: str, data: Dict[str, Any]) -> None:
    """Write JSON to path atomically: tmp file, fsync, rename, fsync dir."""
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(data, fh, separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    try:
        dfd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(dfd)
    except OSError:
        pass
    finally:
        os.close(dfd)


def read_snapshot(path: str) -> Dict[str, Any]:
    """Read a snapshot file.

    Raises:
        SnapshotError: if missing, unreadable or not valid JSON.
    """
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as exc:
        raise SnapshotError(f"Cannot read snapshot {path}: {exc}") from exc


def load_or_rebuild(
    loader: Callable[[Dict[str, Any]], T],
    path: str,
    rebuild: Callable[[], T],
) -> T:
    """Restore from ``path`` with ``loader``; on any snapshot error call ``rebuild``."""
    try:
        return loader(read_snapshot(path))
    except (SnapshotError, KeyError, TypeError, ValueError, IndexError,
            AttributeError, RecursionError, MemoryError):
        return rebuild()
