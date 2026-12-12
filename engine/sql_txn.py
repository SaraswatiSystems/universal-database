"""SQL transaction control: BEGIN / COMMIT / ROLLBACK / SAVEPOINT (F8).

The session transaction lives in a ContextVar (``_SQL_TXN``), so it is per
thread (and per asyncio task). Its value maps an engine key to a state dict
``{'txn_id': str | None, 'savepoints': [(name, undo_len, feed_len)]}``.
Servers that serve one session from many threads (the HTTP gateway) keep the
state themselves and :func:`bind` it around each call.
"""
import contextlib
import contextvars
import logging
import re
import uuid
from typing import Any, Dict, Iterator, List, Optional

from services.data_plane.core.transaction.interface import IsolationLevel

logger = logging.getLogger(__name__)

_SQL_TXN: contextvars.ContextVar = contextvars.ContextVar('_SQL_TXN', default=None)

NOT_TXN = object()  # execute(): the query is not a txn-control statement

_HEADS = frozenset({'BEGIN', 'START', 'COMMIT', 'END', 'ROLLBACK', 'ABORT',
                    'SAVEPOINT', 'RELEASE'})
_ISO = (r'(?:\s+ISOLATION\s+LEVEL\s+(READ\s+UNCOMMITTED|READ\s+COMMITTED|'
        r'REPEATABLE\s+READ|SERIALIZABLE))?')
_BEGIN = re.compile(r'(?:BEGIN(?:\s+(?:TRANSACTION|WORK))?|START\s+TRANSACTION)' + _ISO,
                    re.IGNORECASE)
_COMMIT = re.compile(r'(?:COMMIT|END)(?:\s+(?:TRANSACTION|WORK))?', re.IGNORECASE)
_ROLLBACK = re.compile(r'(?:ROLLBACK|ABORT)(?:\s+(?:TRANSACTION|WORK))?', re.IGNORECASE)
_ROLLBACK_TO = re.compile(r'ROLLBACK(?:\s+(?:TRANSACTION|WORK))?\s+TO\s+(?:SAVEPOINT\s+)?'
                          r'([A-Za-z_][A-Za-z0-9_]*)', re.IGNORECASE)
_SAVEPOINT = re.compile(r'SAVEPOINT\s+([A-Za-z_][A-Za-z0-9_]*)', re.IGNORECASE)
_RELEASE = re.compile(r'RELEASE(?:\s+SAVEPOINT)?\s+([A-Za-z_][A-Za-z0-9_]*)', re.IGNORECASE)


def new_state() -> Dict[str, Any]:
    """A fresh, empty session-transaction state."""
    return {'txn_id': None, 'savepoints': []}


def _key(engine: Any) -> str:
    k = engine.__dict__.get('_sql_txn_key')
    if k is None:
        k = engine.__dict__['_sql_txn_key'] = uuid.uuid4().hex
    return k


def state(engine: Any, create: bool = False) -> Optional[Dict[str, Any]]:
    """This context's state for ``engine`` (None if none and not ``create``)."""
    m = _SQL_TXN.get()
    k = _key(engine)
    st = m.get(k) if m else None
    if st is None and create:
        m = dict(m) if m else {}
        st = m[k] = new_state()
        _SQL_TXN.set(m)
    return st


@contextlib.contextmanager
def bind(engine: Any, st: Dict[str, Any]) -> Iterator[Dict[str, Any]]:
    """Make ``st`` the session-transaction state of ``engine`` for the block."""
    m = dict(_SQL_TXN.get() or {})
    m[_key(engine)] = st
    tok = _SQL_TXN.set(m)
    try:
        yield st
    finally:
        _SQL_TXN.reset(tok)


def current_txn(engine: Any) -> Optional[str]:
    """The session txn of this context, or None (a stale ended txn is cleared)."""
    m = _SQL_TXN.get()
    if not m:
        return None
    st = m.get(engine.__dict__.get('_sql_txn_key'))
    if not st or not st['txn_id']:
        return None
    if st['txn_id'] not in engine._txn_threads():
        st['txn_id'], st['savepoints'][:] = None, []  # ended outside SQL
        return None
    return st['txn_id']


def clear(engine: Any, txn_id: str) -> None:
    """Forget ``txn_id`` as this context's session txn (after commit/rollback)."""
    m = _SQL_TXN.get()
    if not m:
        return
    st = m.get(engine.__dict__.get('_sql_txn_key'))
    if st and st['txn_id'] == txn_id:
        st['txn_id'], st['savepoints'][:] = None, []


def is_txn_statement(query: str) -> bool:
    """Cheap test: does ``query`` start with a transaction-control keyword?"""
    head = query.lstrip().split(None, 1)[:1]
    return bool(head) and head[0].rstrip(';').upper() in _HEADS


def execute(engine: Any, query: str, txn_id: Optional[str] = None) -> Any:
    """Run one transaction-control statement; ``NOT_TXN`` if ``query`` is not one.

    BEGIN returns the txn id; COMMIT/ROLLBACK/SAVEPOINT/RELEASE return None.
    """
    q = query.strip().rstrip(';').strip()
    from services.data_plane.core.procedures.plsql_executor import current_procedure_txn
    if current_procedure_txn() is not None and is_txn_statement(q):
        # AUD6-2: a procedure body runs in one txn owned by the outermost call;
        # ending or splitting it from inside would break atomicity.
        raise RuntimeError("Transaction control is not allowed inside a stored procedure")
    m = _BEGIN.fullmatch(q)
    if m:
        st = state(engine, create=True)
        if current_txn(engine):
            raise RuntimeError("A transaction is already in progress (nested BEGIN)")
        if txn_id is not None:
            raise RuntimeError("BEGIN inside an explicit transaction (txn_id given)")
        iso = IsolationLevel.READ_COMMITTED
        if m.group(1):
            iso = IsolationLevel[re.sub(r'\s+', '_', m.group(1).upper())]
        tx = engine.begin_transaction(iso)
        st['txn_id'], st['savepoints'] = tx, []
        return tx
    m = _ROLLBACK_TO.fullmatch(q)
    if m:
        tx, st = _need_txn(engine, txn_id, 'ROLLBACK TO SAVEPOINT')
        i = _find(st, m.group(1))
        _, undo_len, feed_len = st['savepoints'][i]
        engine.rollback_to_savepoint(tx, (undo_len, feed_len))
        del st['savepoints'][i + 1:]  # the savepoint itself stays (SQL standard)
        return None
    if _COMMIT.fullmatch(q) or _ROLLBACK.fullmatch(q):
        commit = q[:1].upper() in ('C', 'E')
        tx = txn_id or current_txn(engine)
        if not tx:
            logger.warning("%s with no transaction in progress: ignored",
                           'COMMIT' if commit else 'ROLLBACK')
            return None
        if commit:
            engine.commit_transaction(tx)
        else:
            engine.rollback_transaction(tx)
        clear(engine, tx)
        return None
    m = _SAVEPOINT.fullmatch(q)
    if m:
        tx, st = _need_txn(engine, txn_id, 'SAVEPOINT')
        name = m.group(1).lower()
        undo_len, feed_len = engine.savepoint_mark(tx)
        st['savepoints'].append((name, undo_len, feed_len))
        return None
    m = _RELEASE.fullmatch(q)
    if m:
        _, st = _need_txn(engine, txn_id, 'RELEASE SAVEPOINT')
        del st['savepoints'][_find(st, m.group(1)):]
        return None
    return NOT_TXN


def _need_txn(engine: Any, txn_id: Optional[str], what: str):
    st = state(engine, create=True)
    cur = current_txn(engine)
    tx = txn_id or cur
    if not tx:
        raise RuntimeError(f"{what} requires a transaction in progress")
    if txn_id is not None and txn_id != cur:
        # explicit txn_id: savepoints are tracked per txn in its own list
        sps = engine.__dict__.setdefault('_sql_txn_explicit_sps', {})
        if txn_id not in engine._txn_threads():
            sps.pop(txn_id, None)
            raise RuntimeError(f"Transaction '{txn_id}' is not active")
        return tx, {'txn_id': txn_id, 'savepoints': sps.setdefault(txn_id, [])}
    return tx, st


def _find(st: Dict[str, Any], name: str) -> int:
    name = name.lower()
    sps: List[tuple] = st['savepoints']
    for i in range(len(sps) - 1, -1, -1):
        if sps[i][0] == name:
            return i
    raise ValueError(f"Savepoint '{name}' does not exist")
