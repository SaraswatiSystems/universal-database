#!/usr/bin/env python3
"""backup_cli - offline list / verify / restore of engine backups (BKP2-7).

    python3 tools/backup_cli.py --data-dir DIR --storage-type {file,lsm,btree}
        [--backup-dir DIR] [--max-backup-bytes N] <command> [args]

    list                         list the backups in the backup dir
    verify ID | --all            check HMAC signature and file binding
    restore ID [--tables T ...] [--force --confirm]

The data dir must be closed: the CLI takes the single-writer lock and exits 3
when another engine holds it. ``list``/``verify`` use a standalone
BackupManager that never creates, regenerates or rotates the HMAC key;
``restore`` (file/lsm only: the facade's btree storage is in-memory, so
btree supports list/verify only) opens a ``DatabaseEngine`` briefly so the restore runs through the
facade's atomic restore path (indexes, constraints, sidecar extras).

Every command prints one JSON object on stdout: ``{"ok": true, ...}`` or
``{"ok": false, "error": {"type", "message"}}``. No tracebacks, key bytes or
key paths are ever printed.

Exit codes: 0 success, 1 refused / invalid backup / other error, 2 usage,
3 data dir locked, 4 HMAC key missing, 5 restore reported errors,
6 backup larger than ``--max-backup-bytes``.

``restore --tables`` names must all be in the backup's table list; unknown
names are refused (exit 1) before the engine is opened, nothing changed.
``restore`` needs ``enable_admin`` (the facade's backup manager lives there);
to keep the engine from logging a one-time bootstrap admin password, the CLI
opens it with ``bootstrap_password_sink`` set to a discarding callable
(BKP2-7-F2) and never prints it (an already-persisted admin account is
unaffected).

Operator notes: a symlinked ``--backup-dir`` (or data dir) is followed; this
is an operator tool run by the data-dir owner, not a confinement boundary.
An interrupted HMAC key rotation is not finished by ``list``/``verify`` (they
never write the key); open a ``DatabaseEngine`` on the data dir to finish it.
"""
import argparse
import json
import os
import sys
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2
EXIT_LOCKED = 3
EXIT_KEY_MISSING = 4
EXIT_RESTORE_ERRORS = 5
EXIT_TOO_LARGE = 6


class _UsageError(Exception):
    """Bad command line (exit 2)."""


class _CliError(Exception):
    """Expected failure with a fixed exit code and a safe message."""

    def __init__(self, code: int, etype: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.etype = etype
        self.message = message


class _Parser(argparse.ArgumentParser):
    """argparse that raises instead of printing usage text and exiting."""

    def error(self, message: str) -> None:  # type: ignore[override]
        raise _UsageError(message)


def _build_parser() -> _Parser:
    """Return the command-line parser."""
    p = _Parser(prog="backup_cli.py", add_help=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--storage-type", required=True, choices=("file", "lsm", "btree"))
    p.add_argument("--backup-dir", default=None)
    p.add_argument("--max-backup-bytes", type=int, default=None)
    sub = p.add_subparsers(dest="command", parser_class=_Parser)
    sub.required = True
    sub.add_parser("list")
    v = sub.add_parser("verify")
    v.add_argument("backup_id", nargs="?")
    v.add_argument("--all", action="store_true")
    r = sub.add_parser("restore")
    r.add_argument("backup_id")
    r.add_argument("--tables", nargs="+", default=None)
    r.add_argument("--force", action="store_true")
    r.add_argument("--confirm", action="store_true")
    return p


def _resolve_dirs(args: argparse.Namespace) -> Tuple[str, str]:
    """Validate and return ``(data_dir, backup_dir)``; both must already exist."""
    data_dir = os.path.abspath(args.data_dir)
    if not os.path.isdir(data_dir):
        raise _CliError(EXIT_ERROR, "NotFound", "data dir does not exist")
    backup_dir = os.path.abspath(args.backup_dir) if args.backup_dir \
        else os.path.join(data_dir, "_backups")
    if not os.path.isdir(backup_dir):
        raise _CliError(EXIT_ERROR, "NotFound", "backup dir does not exist")
    if args.max_backup_bytes is not None and args.max_backup_bytes <= 0:
        raise _UsageError("--max-backup-bytes must be a positive integer")
    return data_dir, backup_dir


def _check_id(backup_id: Any) -> str:
    """Refuse malformed ids (path separators, ``..``) before touching files."""
    from services.data_plane.optional.admin.backup import _valid_backup_id
    if not _valid_backup_id(backup_id):
        raise _CliError(EXIT_ERROR, "InvalidBackupId", "invalid backup id")
    return backup_id


def _lock(data_dir: str) -> Any:
    """Take the data-dir lock; exit 3 when another engine holds it."""
    from engine.dir_lock import DataDirLockedError, acquire_dir_lock
    try:
        return acquire_dir_lock(data_dir)
    except DataDirLockedError:
        raise _CliError(EXIT_LOCKED, "DataDirLockedError",
                        "data dir is locked by another engine") from None


def _readonly_manager(backup_dir: str, max_backup_bytes: Optional[int]) -> Any:
    """Standalone BackupManager that never creates or rotates the HMAC key."""
    from services.data_plane.optional.admin.backup import BackupManager

    class _ReadOnlyManager(BackupManager):
        def _init_key(self, regenerate: bool) -> None:  # no key writes offline
            return None

    def _no_restore(_t: str, _rows: List[Dict[str, Any]], *_a: Any) -> bool:
        raise RuntimeError("restore requires the DatabaseEngine facade")

    kw: Dict[str, Any] = {}
    if max_backup_bytes is not None:
        kw["max_backup_bytes"] = max_backup_bytes
    return _ReadOnlyManager(lambda: {}, _no_restore, lambda: {},
                            backup_dir=backup_dir, regenerate_key=False, **kw)


def _require_key(mgr: Any) -> None:
    """Exit 4 when the HMAC key is missing."""
    if not mgr.key_status().get("key_present"):
        raise _CliError(EXIT_KEY_MISSING, "key_missing", "backup HMAC key is missing")


def _info(b: Any) -> Dict[str, Any]:
    """JSON-safe backup summary (no file paths, no checksum)."""
    def _ts(v: Any) -> Optional[str]:
        return v.isoformat() if v is not None else None
    return {"backup_id": b.backup_id,
            "type": getattr(b.backup_type, "name", str(b.backup_type)),
            "status": getattr(b.status, "name", str(b.status)),
            "started_at": _ts(b.started_at), "completed_at": _ts(b.completed_at),
            "size_bytes": b.size_bytes, "tables": list(b.tables),
            "base_backup_id": b.base_backup_id}


def _cmd_list(args: argparse.Namespace, data_dir: str, backup_dir: str) -> Dict[str, Any]:
    """``list``: every backup known to the manager."""
    lock = _lock(data_dir)
    mgr = None
    try:
        mgr = _readonly_manager(backup_dir, args.max_backup_bytes)
        _require_key(mgr)
        items = sorted((_info(b) for b in mgr.list_backups()),
                       key=lambda d: (d["started_at"] or "", d["backup_id"]))
        return {"ok": True, "backups": items}
    finally:
        if mgr is not None:
            mgr.close()
        lock.release()


def _cmd_verify(args: argparse.Namespace, data_dir: str, backup_dir: str) -> Dict[str, Any]:
    """``verify ID`` / ``verify --all``: nonzero exit if any backup fails."""
    if bool(args.all) == bool(args.backup_id):
        raise _UsageError("verify needs exactly one of ID or --all")
    if args.backup_id:
        _check_id(args.backup_id)
    lock = _lock(data_dir)
    mgr = None
    try:
        mgr = _readonly_manager(backup_dir, args.max_backup_bytes)
        _require_key(mgr)
        ids = sorted(b.backup_id for b in mgr.list_backups()) if args.all \
            else [args.backup_id]
        results = {bid: bool(mgr.verify_backup(bid)) for bid in ids}
    finally:
        if mgr is not None:
            mgr.close()
        lock.release()
    bad = sorted(k for k, ok in results.items() if not ok)
    if bad:
        raise _CliError(EXIT_ERROR, "VerifyFailed",
                        f"{len(bad)} backup(s) failed verification: {', '.join(bad)}")
    return {"ok": True, "verified": results}


def _cmd_restore(args: argparse.Namespace, data_dir: str, backup_dir: str) -> Dict[str, Any]:
    """``restore ID``: open the engine briefly and restore through the facade."""
    if args.force and not args.confirm:
        raise _UsageError("--force requires --confirm")
    _check_id(args.backup_id)
    if args.storage_type == "btree":
        # The facade's btree storage is in-memory only (registry.py ignores
        # data_dir): a restore would be discarded when the engine closes.
        raise _CliError(EXIT_ERROR, "Unsupported",
                        "btree storage is in-memory; offline restore is not possible")
    # Pre-check (key present, backup known) without opening the engine.
    lock = _lock(data_dir)
    mgr = None
    try:
        mgr = _readonly_manager(backup_dir, args.max_backup_bytes)
        _require_key(mgr)
        known = {b.backup_id: b for b in mgr.list_backups()}
        if args.backup_id not in known:
            raise _CliError(EXIT_ERROR, "NotFound", "unknown backup id")
        if args.tables is not None:
            have = set(known[args.backup_id].tables or ())
            unknown = sorted(set(args.tables) - have)
            if unknown:
                raise _CliError(EXIT_ERROR, "UnknownTables",
                                "tables not in backup: " + ", ".join(unknown)[:300])
    finally:
        if mgr is not None:
            mgr.close()
        lock.release()  # the engine (file/lsm) takes the lock itself
    from engine.database_engine import DatabaseEngine
    # BKP2-7-F2: discard the one-time bootstrap admin password instead of
    # letting the engine log it (offline restore never logs in).
    cfg: Dict[str, Any] = {"storage_type": args.storage_type, "data_dir": data_dir,
                           "enable_admin": True, "backup_dir": backup_dir,
                           "bootstrap_password_sink": lambda _pw: None}
    if args.max_backup_bytes is not None:
        cfg["max_backup_bytes"] = args.max_backup_bytes
    db = None
    try:
        try:
            db = DatabaseEngine(cfg)
        except Exception as exc:
            from engine.dir_lock import DataDirLockedError
            if isinstance(exc, DataDirLockedError):
                raise _CliError(EXIT_LOCKED, "DataDirLockedError",
                                "data dir is locked by another engine") from None
            raise
        ok = db.backup_restore(args.backup_id, tables=args.tables, force=bool(args.force))
        errors = [{"extra": str(e.get("extra")), "error": str(e.get("error"))}
                  for e in (db.backup_restore_errors or [])]
        if errors:
            raise _CliError(EXIT_RESTORE_ERRORS, "RestorePersistErrors",
                            "restore committed but sidecar persist failed for: "
                            + ", ".join(e["extra"] for e in errors))
        if not ok:
            raise _CliError(EXIT_ERROR, "RestoreFailed", "restore failed")
        return {"ok": True, "restored": args.backup_id, "tables": args.tables}
    finally:
        if db is not None:
            db.close()


_COMMANDS = {"list": _cmd_list, "verify": _cmd_verify, "restore": _cmd_restore}


def _classify(exc: BaseException) -> Tuple[int, str, str]:
    """Map an exception to ``(exit code, type, safe message)``."""
    from services.data_plane.optional.admin.backup import (
        BackupKeyMissingError, BackupRestoreRefused, BackupTooLargeError)
    name = type(exc).__name__
    if isinstance(exc, BackupTooLargeError):
        return EXIT_TOO_LARGE, name, "backup exceeds the size cap"
    if isinstance(exc, BackupKeyMissingError):
        return EXIT_KEY_MISSING, "key_missing", "backup HMAC key is missing"
    if isinstance(exc, (BackupRestoreRefused, ValueError, KeyError)):
        # Messages from these are about backup ids/tables, never key material;
        # keep them short and strip anything that looks like a path.
        msg = str(exc.args[0]) if exc.args else name
        if os.sep in msg:
            msg = name
        return EXIT_ERROR, name, msg[:300]
    return EXIT_ERROR, name, name


def main(argv: Optional[List[str]] = None) -> int:
    """CLI entry point; returns the process exit code."""
    out: Dict[str, Any]
    try:
        args = _build_parser().parse_args(argv)
        data_dir, backup_dir = _resolve_dirs(args)
        out = _COMMANDS[args.command](args, data_dir, backup_dir)
        code = EXIT_OK
    except SystemExit as exc:  # --help
        return int(exc.code or 0)
    except _UsageError as exc:
        out, code = {"ok": False, "error": {"type": "usage", "message": str(exc)}}, EXIT_USAGE
    except _CliError as exc:
        out, code = {"ok": False, "error": {"type": exc.etype, "message": exc.message}}, exc.code
    except Exception as exc:  # noqa: BLE001 - never print a traceback
        code, etype, msg = _classify(exc)
        out = {"ok": False, "error": {"type": etype, "message": msg}}
    sys.stdout.write(json.dumps(out, default=str) + "\n")
    sys.stdout.flush()
    return code


if __name__ == "__main__":
    sys.exit(main())
