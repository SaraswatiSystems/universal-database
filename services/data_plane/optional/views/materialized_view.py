# Materialized Views
# Phase 11.2: Pre-computed query results with automatic refresh

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set
from datetime import datetime, timedelta
from enum import Enum
import contextlib
import inspect
import logging
import re
import threading
import time

_log = logging.getLogger(__name__)


class ViewNotFoundError(KeyError):
    """Raised when a materialized view does not exist."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.view_name = name

    def __str__(self) -> str:
        return f"View '{self.view_name}' does not exist"


class ViewRefreshError(RuntimeError):
    """Raised when a view has no servable snapshot because refresh failed."""

    def __init__(self, name: str, reason: str) -> None:
        super().__init__(f"View '{name}' refresh failed: {reason}")
        self.view_name = name
        self.reason = reason


class ViewRefreshLimitError(ViewRefreshError):
    """A refresh exceeded the row cap or its deadline (AUD4-3).

    The previous snapshot (if any) is left intact and keeps being served.
    ``limit`` is ``'rows'`` or ``'timeout'``.
    """

    def __init__(self, name: str, limit: str, reason: str) -> None:
        super().__init__(name, reason)
        self.limit = limit


DEFAULT_MAX_VIEW_ROWS = 1_000_000


VIEW_SELECT_ONLY_MSG = "view definition must be a single SELECT or WITH ... SELECT statement"

# Words that never appear (unquoted) in a read-only view query. Matched on
# tokenizer IDENT tokens, so string literals, quoted identifiers and comments
# do not count. REPLACE is allowed as a function call (``REPLACE(``).
_NON_SELECT_WORDS = frozenset({
    "INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT", "REPLACE", "CREATE", "DROP",
    "ALTER", "TRUNCATE", "GRANT", "REVOKE", "PRAGMA", "CALL", "EXEC", "EXECUTE",
    "VACUUM", "ATTACH", "DETACH", "INTO", "RETURNING",
})


def validate_select_only(query: Any) -> None:
    """Fail closed unless ``query`` is one SELECT or WITH ... SELECT (AUD4-1).

    Classified with the SQL expression tokenizer, never executed. One trailing
    ``;`` is allowed; any other statement separator, any DML/DDL/control word,
    or text the tokenizer cannot read is rejected.

    Raises:
        ValueError: with the fixed :data:`VIEW_SELECT_ONLY_MSG`.
    """
    from services.data_plane.optional.query.sql_expr import tokenize
    if not isinstance(query, str):
        raise ValueError(VIEW_SELECT_ONLY_MSG)
    text = query.strip()
    if text.endswith(";"):
        text = text[:-1]
    try:
        toks = tokenize(text)  # ';' (or any unknown character) raises
    except Exception:
        raise ValueError(VIEW_SELECT_ONLY_MSG) from None
    if len(toks) < 2 or toks[0].kind != "KW" or toks[0].value not in ("SELECT", "WITH"):
        raise ValueError(VIEW_SELECT_ONLY_MSG)
    has_select = False
    for i, tk in enumerate(toks):
        if tk.kind == "KW" and tk.value == "SELECT":
            has_select = True
        if tk.kind != "IDENT" or tk.text[:1] in ('"', "`"):
            continue
        w = tk.value.upper()
        if w in _NON_SELECT_WORDS:
            nxt = toks[i + 1]
            if w == "REPLACE" and nxt.kind == "OP" and nxt.value == "(":
                continue
            raise ValueError(VIEW_SELECT_ONLY_MSG)
    if not has_select:
        raise ValueError(VIEW_SELECT_ONLY_MSG)


def _accepts_kwarg(fn: Any, kw: str) -> bool:
    """True if ``fn`` can be called with keyword ``kw``."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return kw in params or any(p.kind == p.VAR_KEYWORD for p in params.values())


class RefreshStrategy(Enum):
    """Refresh strategies for materialized views."""
    MANUAL = "MANUAL"  # Refresh only on explicit request
    ON_COMMIT = "ON_COMMIT"  # Refresh after each commit affecting source tables
    PERIODIC = "PERIODIC"  # Refresh at regular intervals
    ON_DEMAND = "ON_DEMAND"  # Refresh when accessed if stale


class ViewState(Enum):
    """State of a materialized view."""
    VALID = "VALID"
    STALE = "STALE"
    REFRESHING = "REFRESHING"
    INVALID = "INVALID"


@dataclass
class ViewDefinition:
    """Definition of a materialized view."""
    name: str
    query: str
    source_tables: Set[str]
    refresh_strategy: RefreshStrategy = RefreshStrategy.MANUAL
    refresh_interval_seconds: Optional[int] = None  # For PERIODIC
    staleness_threshold_seconds: Optional[int] = None  # For ON_DEMAND
    indexes: List[str] = field(default_factory=list)  # Columns to index
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class MaterializedView:
    """Materialized view instance."""
    definition: ViewDefinition
    data: List[Dict[str, Any]]
    state: ViewState
    created_at: datetime
    refreshed_at: Optional[datetime]
    row_count: int
    size_bytes: int
    refresh_count: int = 0
    last_error: Optional[str] = None
    last_exception: Optional[BaseException] = field(default=None, repr=False, compare=False)

    @property
    def name(self) -> str:
        return self.definition.name

    def is_stale(self) -> bool:
        """Check if view needs refresh."""
        if self.state != ViewState.VALID:
            return True

        if self.definition.refresh_strategy == RefreshStrategy.ON_DEMAND:
            if self.refreshed_at and self.definition.staleness_threshold_seconds:
                age = (datetime.utcnow() - self.refreshed_at).total_seconds()
                return age > self.definition.staleness_threshold_seconds

        return False


class MaterializedViewManager:
    """Manager for materialized views.

    ``external_periodic`` (default False): when True, PERIODIC views are
    refreshed by the host (the engine's maintenance scheduler) and the
    manager's own refresh thread is never started.

    Handles creation, refresh, and querying of materialized views.

    Example:
        manager = MaterializedViewManager(execute_query_fn)

        # Create a materialized view
        view_def = ViewDefinition(
            name="active_users_summary",
            query="SELECT department, COUNT(*) as count FROM users WHERE active = 1 GROUP BY department",
            source_tables={"users"},
            refresh_strategy=RefreshStrategy.ON_COMMIT
        )
        manager.create_view(view_def)

        # Query the view (fast - uses pre-computed data)
        results = manager.query_view("active_users_summary")

        # Invalidate when source data changes
        manager.invalidate_for_table("users")

        # Refresh the view
        manager.refresh_view("active_users_summary")
    """

    def __init__(
        self,
        execute_query_fn: Callable[[str], List[Dict[str, Any]]],
        auto_refresh: bool = True,
        max_rows: Optional[int] = DEFAULT_MAX_VIEW_ROWS,
        refresh_timeout_s: Optional[float] = None
    ):
        """Initialize view manager.

        Args:
            execute_query_fn: Function to execute SQL queries. If it accepts a
                ``timeout_s`` keyword (``SQLQueryService.execute`` does), the
                refresh deadline is passed to it.
            auto_refresh: Whether to auto-refresh on query if stale
            max_rows: Row cap per refresh (None = unbounded). A refresh that
                yields more rows raises ``ViewRefreshLimitError``.
            refresh_timeout_s: Default refresh deadline in seconds (None = none).
        """
        self._execute_query = execute_query_fn
        self._exec_takes_timeout = _accepts_kwarg(execute_query_fn, 'timeout_s')
        self._rel_takes_timeout = False
        self._max_rows = self._check_max_rows(max_rows)
        self._refresh_timeout_s = self._check_timeout(refresh_timeout_s)
        self._auto_refresh = auto_refresh

        # Views: name -> MaterializedView
        self._views: Dict[str, MaterializedView] = {}

        # Table -> view names (for invalidation)
        self._table_views: Dict[str, Set[str]] = {}

        # View -> views its query reads (view-on-view dependency graph)
        self._view_deps: Dict[str, Set[str]] = {}

        # Optional executor taking (query, relations) where relations maps a
        # referenced view name to its rows; needed for views over views.
        self._execute_with_relations: Optional[Callable[..., List[Dict[str, Any]]]] = None

        # Per-view refresh locks: one refresh of a view at a time (closes the
        # double-refresh window when concurrent readers all see it stale).
        self._refresh_locks: Dict[str, threading.RLock] = {}

        # Observers notified around every full refresh snapshot (e.g. an
        # IncrementalRefreshManager that must drop deltas the snapshot holds).
        # Each provides full_refresh_scope(name) -> context manager yielding
        # a commit() callable invoked once the new data is published.
        self._refresh_observers: List[Any] = []

        # Indexes: (view_name, column) -> {value: [row_indices]}
        self._indexes: Dict[tuple, Dict[Any, List[int]]] = {}

        self._lock = threading.RLock()

        # Background refresh thread state
        self._refresh_thread: Optional[threading.Thread] = None
        self._stop_refresh = threading.Event()
        self.external_periodic = False  # AUD4-P3: host schedules PERIODIC
        #: Seconds between periodic-refresh passes (tests may lower it).
        self._periodic_check_s = 10.0

    def create_view(
        self,
        definition: ViewDefinition,
        refresh_now: bool = True
    ) -> MaterializedView:
        """Create a new materialized view.

        Args:
            definition: View definition
            refresh_now: Whether to populate immediately

        Returns:
            Created materialized view

        Raises:
            ValueError: If view already exists
        """
        validate_select_only(definition.query)  # before any execution (AUD4-1)
        with self._lock:
            if definition.name in self._views:
                raise ValueError(f"View {definition.name} already exists")
            if definition.name in definition.source_tables:
                raise ValueError(f"View {definition.name} cannot reference itself (cycle)")
            deps = {t for t in definition.source_tables if t in self._views}
            if deps and self._execute_with_relations is None:
                raise ValueError(
                    f"View {definition.name} reads view(s) {sorted(deps)} but no "
                    f"relation-aware executor is configured")
            # Dependencies must already exist, so a new view cannot close a
            # cycle unless the graph is already corrupt; check anyway.
            seen: Set[str] = set()
            stack = list(deps)
            while stack:
                d = stack.pop()
                if d == definition.name:
                    raise ValueError(f"View {definition.name} would create a dependency cycle")
                if d not in seen:
                    seen.add(d)
                    stack.extend(self._view_deps.get(d, ()))

            # Create view
            view = MaterializedView(
                definition=definition,
                data=[],
                state=ViewState.INVALID,
                created_at=datetime.utcnow(),
                refreshed_at=None,
                row_count=0,
                size_bytes=0
            )

            self._views[definition.name] = view
            self._view_deps[definition.name] = deps
            self._refresh_locks[definition.name] = threading.RLock()

            # Register source table dependencies
            for table in definition.source_tables:
                if table not in self._table_views:
                    self._table_views[table] = set()
                self._table_views[table].add(definition.name)

        # Populate if requested
        if refresh_now:
            try:
                self.refresh_view(definition.name)
            except ViewRefreshLimitError:
                # Same as any other failed first refresh: the view exists,
                # INVALID, with the cause in last_error/last_exception.
                pass

        # Start periodic refresh if needed
        # (AUD4-P3: a host with its own scheduler sets external_periodic)
        if (definition.refresh_strategy == RefreshStrategy.PERIODIC
                and not self.external_periodic):
            self._ensure_refresh_thread()

        return view

    def set_relation_executor(self, fn: Callable[..., List[Dict[str, Any]]]) -> None:
        """Install ``fn(query, relations)`` used to refresh views that read views.

        If ``fn`` accepts a ``timeout_s`` keyword the refresh deadline is
        passed to it; otherwise the deadline is only checked around the call.
        """
        self._execute_with_relations = fn
        self._rel_takes_timeout = _accepts_kwarg(fn, 'timeout_s')

    @staticmethod
    def _check_max_rows(max_rows: Any) -> Optional[int]:
        if max_rows is None:
            return None
        if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows <= 0:
            raise ValueError("max_rows must be a positive integer or None")
        return max_rows

    @staticmethod
    def _check_timeout(timeout_s: Any) -> Optional[float]:
        if timeout_s is None:
            return None
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
            raise ValueError("timeout_s must be a number of seconds or None")
        t = float(timeout_s)
        if not (t > 0) or t == float('inf'):
            raise ValueError("timeout_s must be a positive finite number")
        return t

    def set_limits(self, max_rows: Any = DEFAULT_MAX_VIEW_ROWS,
                   refresh_timeout_s: Any = None) -> None:
        """Set the per-refresh row cap and default deadline (validated)."""
        m = self._check_max_rows(max_rows)
        t = self._check_timeout(refresh_timeout_s)
        with self._lock:
            self._max_rows, self._refresh_timeout_s = m, t

    def get_limits(self) -> Dict[str, Any]:
        """Return ``{'max_rows': ..., 'refresh_timeout_s': ...}``."""
        with self._lock:
            return {'max_rows': self._max_rows,
                    'refresh_timeout_s': self._refresh_timeout_s}

    def view_dependencies(self, name: str) -> Set[str]:
        """Views that ``name``'s query reads directly."""
        with self._lock:
            return set(self._view_deps.get(name, ()))

    def dependents_of(self, name: str) -> List[str]:
        """Every view that transitively reads ``name`` (dependents before
        their own dependents are not guaranteed; order is BFS)."""
        with self._lock:
            out: List[str] = []
            frontier = [name]
            while frontier:
                cur = frontier.pop(0)
                for v, deps in self._view_deps.items():
                    if cur in deps and v not in out and v != name:
                        out.append(v)
                        frontier.append(v)
            return out

    def drop_view(self, name: str, cascade: bool = False) -> bool:
        """Drop a materialized view.

        Args:
            name: View name
            cascade: Also drop every view that (transitively) reads this one.

        Returns:
            True if view was dropped

        Raises:
            ValueError: If other views depend on it and ``cascade`` is False.
        """
        with self._lock:
            if name not in self._views:
                return False
            dependents = self.dependents_of(name)
            if dependents and not cascade:
                raise ValueError(
                    f"Cannot drop view {name}: views {sorted(dependents)} depend on it "
                    f"(use cascade=True)")
            for dep in reversed(dependents):
                self._drop_one(dep)
            self._drop_one(name)
            return True

    def _drop_one(self, name: str) -> None:
        """Remove one view (caller holds the lock)."""
        with self._lock:
            if name not in self._views:
                return

            view = self._views[name]

            # Remove from table index
            for table in view.definition.source_tables:
                if table in self._table_views:
                    self._table_views[table].discard(name)

            # Remove indexes
            self._remove_view_indexes(name)

            # Remove view
            del self._views[name]
            self._view_deps.pop(name, None)
            self._refresh_locks.pop(name, None)

    def refresh_view(self, name: str, force: bool = False,
                     timeout_s: Optional[float] = None) -> bool:
        """Refresh a materialized view.

        Args:
            name: View name
            force: Force refresh even if valid
            timeout_s: Deadline in seconds for this refresh (None = the
                manager default). Passed to the SQL executor as
                ``execute(timeout_s=)`` when it accepts it.

        Returns:
            True if refresh succeeded, False on other refresh failures (the
            cause is kept in ``last_error`` / ``last_exception``).

        Raises:
            ViewRefreshLimitError: the result exceeded the row cap or the
                deadline passed; the previous snapshot and state are kept.
            ValueError: ``timeout_s`` is not a positive finite number.
        """
        t = self._check_timeout(timeout_s)
        with self._lock:
            rlock = self._refresh_locks.get(name)
            if t is None:
                t = self._refresh_timeout_s
        if rlock is None:
            return False
        deadline = time.monotonic() + t if t is not None else None
        with rlock:
            return self._refresh_locked(name, force, deadline)

    def _run_query(self, name: str, query: str, deps: List[str],
                   relations: Dict[str, List[Dict[str, Any]]],
                   deadline: Optional[float]) -> List[Dict[str, Any]]:
        """Run the view query under the deadline and enforce the row cap."""
        validate_select_only(query)  # stored text is re-checked before every run
        kw: Dict[str, Any] = {}
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ViewRefreshLimitError(name, 'timeout', "refresh deadline exceeded")
            if (self._rel_takes_timeout if deps else self._exec_takes_timeout):
                kw['timeout_s'] = remaining
        try:
            if deps:
                data = self._execute_with_relations(query, relations, **kw)
            else:
                data = self._execute_query(query, **kw)
        except TimeoutError as e:  # e.g. SQLTimeoutError
            raise ViewRefreshLimitError(name, 'timeout', "refresh deadline exceeded") from e
        if deadline is not None and time.monotonic() > deadline:
            raise ViewRefreshLimitError(name, 'timeout', "refresh deadline exceeded")
        max_rows = self._max_rows
        if max_rows is not None and isinstance(data, list) and len(data) > max_rows:
            raise ViewRefreshLimitError(
                name, 'rows', f"result exceeds the row cap of {max_rows}")
        return data

    def _refresh_locked(self, name: str, force: bool,
                        deadline: Optional[float] = None) -> bool:
        """Refresh body; caller holds the view's refresh lock."""
        with self._lock:
            view = self._views.get(name)
            if not view:
                return False

            if view.state == ViewState.VALID and not force and not view.is_stale():
                return True

            deps = sorted(self._view_deps.get(name, ()))
            prior_state = view.state

        try:
            # Resolve referenced views by reading their rows (honouring their
            # own refresh strategy) before marking this one REFRESHING.
            relations: Dict[str, List[Dict[str, Any]]] = {}
            for dep in deps:
                relations[dep] = self.query_view(dep)
                if deadline is not None and time.monotonic() > deadline:
                    raise ViewRefreshLimitError(name, 'timeout', "refresh deadline exceeded")
            with self._lock:
                view.state = ViewState.REFRESHING
            # Execute view query
            with contextlib.ExitStack() as stack:
                # Snapshot under every observer's lock so its cut point is
                # exact: changes recorded before are in the data, later not.
                commits = [stack.enter_context(o.full_refresh_scope(name))
                           for o in list(self._refresh_observers)]
                data = self._run_query(name, view.definition.query, deps,
                                       relations, deadline)
                published = self._publish_refresh(name, view, data)
                if published:
                    for commit in commits:
                        commit()
            return published

        except ViewRefreshLimitError as e:
            # Leave the previous snapshot and its state intact; record why.
            with self._lock:
                if view.state == ViewState.REFRESHING:
                    view.state = prior_state
                view.last_error = str(e)
                view.last_exception = e
            raise
        except Exception as e:
            with self._lock:
                view.state = ViewState.INVALID
                view.last_error = str(e)
                view.last_exception = e
            return False

    def _publish_refresh(self, name: str, view: MaterializedView,
                         data: List[Dict[str, Any]]) -> bool:
        """Install freshly computed rows; False if the view was dropped."""
        with self._lock:
            if self._views.get(name) is not view:
                return False  # dropped meanwhile
            saved = (view.data, view.row_count, view.size_bytes)
            try:
                view.data = data
                view.row_count = len(data)
                view.size_bytes = self._estimate_size(data)
                self._rebuild_indexes(view)
            except BaseException:
                # Keep the previous snapshot whole (and the observers'
                # deltas, which it does not contain) instead of new rows
                # with old indexes.
                view.data, view.row_count, view.size_bytes = saved
                self._rebuild_indexes(view)
                raise
            view.state = ViewState.VALID
            view.refreshed_at = datetime.utcnow()
            view.refresh_count += 1
            view.last_error = None
            view.last_exception = None
            # Views reading this one now see older rows.
            self._mark_stale(self.dependents_of(name))

        return True

    def refresh_all(self) -> Dict[str, bool]:
        """Refresh all materialized views.

        Returns:
            Dict of view_name -> success
        """
        results = {}
        with self._lock:
            view_names = list(self._views.keys())

        for name in view_names:
            try:
                results[name] = self.refresh_view(name, force=True)
            except ViewRefreshLimitError:
                results[name] = False

        return results

    def query_view(
        self,
        name: str,
        predicate: Optional[Callable[[Dict], bool]] = None,
        columns: Optional[List[str]] = None
    ) -> Optional[List[Dict[str, Any]]]:
        """Query a materialized view.

        Args:
            name: View name
            predicate: Optional filter function
            columns: Optional column projection

        Returns:
            Query results.

        Raises:
            ViewNotFoundError: the view does not exist.
            ViewRefreshError: no servable snapshot because refresh failed
                (the cause is chained).
        """
        with self._lock:
            view = self._views.get(name)
            if not view:
                raise ViewNotFoundError(name)

            manual = view.definition.refresh_strategy == RefreshStrategy.MANUAL
            serve_snapshot = manual or not self._auto_refresh
            if serve_snapshot and view.refreshed_at is not None:
                # Includes INVALID after a failed later refresh: the last
                # complete snapshot is still served.
                # MANUAL or auto_refresh=False: serve the last published
                # snapshot (possibly stale) and never refresh here. A refresh
                # in flight swaps view.data atomically in _publish_refresh,
                # so this is always a complete snapshot.
                data = view.data
            else:
                data = None
                need = not serve_snapshot and view.is_stale()

        if data is None:
            if need:
                # refresh_view serialises on the per-view refresh lock and
                # re-checks staleness, so concurrent readers refresh once.
                self.refresh_view(name)
            with self._lock:
                view = self._views.get(name)
                if view is None:
                    raise ViewNotFoundError(name)
                if view.state != ViewState.VALID:
                    if serve_snapshot and view.refreshed_at is not None:
                        data = view.data
                    else:
                        cause = getattr(view, "last_exception", None)
                        err = ViewRefreshError(
                            name, view.last_error or ("never refreshed" if view.refreshed_at is None else f"view is {view.state.value}"))
                        if cause is not None:
                            raise err from cause
                        raise err
                else:
                    data = view.data

        # Apply predicate
        if predicate:
            data = [row for row in data if predicate(row)]

        # Apply projection; otherwise copy so callers never alias the
        # published snapshot (a mutation would corrupt it and its indexes).
        if columns:
            data = [{col: row.get(col) for col in columns} for row in data]
        else:
            data = [dict(row) for row in data]

        return data

    def query_view_indexed(
        self,
        name: str,
        column: str,
        value: Any
    ) -> List[Dict[str, Any]]:
        """Query view using an index.

        Args:
            name: View name
            column: Indexed column
            value: Value to match

        Returns:
            Matching rows
        """
        with self._lock:
            view = self._views.get(name)
            if not view or view.state != ViewState.VALID:
                return []

            index_key = (name, column)
            if index_key not in self._indexes:
                # No index, fall back to scan
                return [row for row in view.data if row.get(column) == value]

            indices = self._indexes[index_key].get(value, [])
            return [view.data[i] for i in indices if i < len(view.data)]

    def views_reading_table(self, table: str) -> List[str]:
        """Every view that reads ``table`` directly or through other views."""
        with self._lock:
            direct = list(self._table_views.get(table, ()))
        out = list(direct)
        for n in direct:
            for d in self.dependents_of(n):
                if d not in out:
                    out.append(d)
        return out

    def invalidate_for_table(self, table: str, refresh: bool = True) -> int:
        """Invalidate views depending on a table.

        Args:
            table: Table name
            refresh: Run ON_COMMIT refreshes (False only marks views STALE,
                e.g. while a rollback restores committed state; AUD4-P3)

        Returns:
            Number of views invalidated
        """
        with self._lock:
            direct = self._table_views.get(table, set())
            view_names: List[str] = list(direct)
            for n in direct:
                for d in self.dependents_of(n):
                    if d not in view_names:
                        view_names.append(d)
            count = 0

            for name in view_names:
                view = self._views.get(name)
                on_commit = (view is not None and view.definition.refresh_strategy
                             == RefreshStrategy.ON_COMMIT)
                # VIEW-ONCOMMIT-SQLTXN: an ON_COMMIT view left STALE (e.g. by a
                # rollback, which only marks) must still refresh on the next
                # commit; only VALID views were handled before.
                # VIEW-ONCOMMIT-LIMIT-RETRY: a view kept STALE because its last
                # refresh hit a row cap / deadline is NOT retried on every
                # commit (that would re-run the over-limit query in the commit
                # path); an explicit refresh_view / view_query still retries.
                limited = (view is not None and view.state == ViewState.STALE
                           and isinstance(view.last_exception, ViewRefreshLimitError))
                if view and (view.state == ViewState.VALID
                             or (refresh and on_commit and not limited
                                 and view.state == ViewState.STALE)):
                    if view.state == ViewState.VALID:
                        count += 1
                    view.state = ViewState.STALE

                    # Auto-refresh if ON_COMMIT
                    if refresh and on_commit:
                        # AUD12-4: a refresh failure must never reach the
                        # writer. A limit error keeps the old snapshot and
                        # the STALE state (restored by _refresh_locked);
                        # any other failure marks the view INVALID. Both
                        # record last_error on the view.
                        self._lock.release()
                        try:
                            self.refresh_view(name)
                        except Exception as e:
                            with self._lock:
                                if view.last_exception is not e:
                                    view.last_error = str(e)
                                    view.last_exception = e
                                if view.state in (ViewState.VALID,
                                                  ViewState.REFRESHING):
                                    view.state = ViewState.STALE
                        finally:
                            self._lock.acquire()

            return count

    def _mark_stale(self, names: List[str]) -> None:
        """Mark VALID views STALE (caller holds the lock)."""
        for n in names:
            v = self._views.get(n)
            if v is not None and v.state == ViewState.VALID:
                v.state = ViewState.STALE

    def get_view(self, name: str) -> Optional[MaterializedView]:
        """Get view metadata.

        Args:
            name: View name

        Returns:
            View or None
        """
        with self._lock:
            return self._views.get(name)

    def list_views(self) -> List[str]:
        """List all view names.

        Returns:
            List of view names
        """
        with self._lock:
            return list(self._views.keys())

    def get_view_stats(self, name: str) -> Optional[Dict[str, Any]]:
        """Get statistics for a view.

        Args:
            name: View name

        Returns:
            View statistics or None
        """
        with self._lock:
            view = self._views.get(name)
            if not view:
                return None

            return {
                "name": view.name,
                "state": view.state.value,
                "row_count": view.row_count,
                "size_bytes": view.size_bytes,
                "created_at": view.created_at.isoformat(),
                "refreshed_at": view.refreshed_at.isoformat() if view.refreshed_at else None,
                "refresh_count": view.refresh_count,
                "source_tables": list(view.definition.source_tables),
                "refresh_strategy": view.definition.refresh_strategy.value,
                "last_error": view.last_error,
            }

    def _rebuild_indexes(self, view: MaterializedView) -> None:
        """Rebuild indexes for a view.

        Args:
            view: Materialized view
        """
        # Remove old indexes
        self._remove_view_indexes(view.name)

        # Build new indexes
        for column in view.definition.indexes:
            index_key = (view.name, column)
            self._indexes[index_key] = {}

            for i, row in enumerate(view.data):
                value = row.get(column)
                if value not in self._indexes[index_key]:
                    self._indexes[index_key][value] = []
                self._indexes[index_key][value].append(i)

    def _remove_view_indexes(self, name: str) -> None:
        """Remove all indexes for a view.

        Args:
            name: View name
        """
        keys_to_remove = [k for k in self._indexes.keys() if k[0] == name]
        for key in keys_to_remove:
            del self._indexes[key]

    def _estimate_size(self, data: List[Dict[str, Any]]) -> int:
        """Estimate size of data in bytes."""
        import json
        try:
            return len(json.dumps(data).encode('utf-8'))
        except (TypeError, ValueError):
            return len(data) * 100

    def _ensure_refresh_thread(self) -> None:
        """Ensure background refresh thread is running."""
        if self._refresh_thread and self._refresh_thread.is_alive():
            return

        self._stop_refresh.clear()
        self._refresh_thread = threading.Thread(
            target=self._periodic_refresh_loop,
            daemon=True
        )
        self._refresh_thread.start()

    def _periodic_refresh_loop(self) -> None:
        """Background loop for periodic refreshes.

        Iterates over a snapshot of the views (create/drop may run
        concurrently) and refreshes outside the manager lock. Every refresh
        and every pass is guarded, so one failing view never kills the
        thread; the failure stays recorded on the view.
        """
        while not self._stop_refresh.is_set():
            try:
                with self._lock:
                    due = []
                    for name, view in list(self._views.items()):
                        d = view.definition
                        if d.refresh_strategy != RefreshStrategy.PERIODIC:
                            continue
                        if not d.refresh_interval_seconds:
                            continue
                        if view.refreshed_at:
                            age = (datetime.utcnow() - view.refreshed_at).total_seconds()
                            if age >= d.refresh_interval_seconds:
                                due.append(name)
                for name in due:
                    if self._stop_refresh.is_set():
                        break
                    try:
                        # Due by age: force, or a VALID view is a no-op.
                        self.refresh_view(name, force=True)
                    except Exception:
                        # recorded on the view; old snapshot kept
                        _log.debug("periodic refresh of a view failed", exc_info=True)
            except Exception:
                _log.debug("periodic refresh pass failed", exc_info=True)

            self._stop_refresh.wait(timeout=self._periodic_check_s)

    def stop_background_refresh(self) -> None:
        """Stop background refresh thread."""
        self._stop_refresh.set()
        if self._refresh_thread:
            self._refresh_thread.join(timeout=5)

    def get_stats(self) -> Dict[str, Any]:
        """Get manager statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            state_counts = {}
            total_rows = 0
            total_size = 0

            for view in self._views.values():
                state = view.state.value
                state_counts[state] = state_counts.get(state, 0) + 1
                total_rows += view.row_count
                total_size += view.size_bytes

            return {
                "total_views": len(self._views),
                "state_counts": state_counts,
                "total_rows": total_rows,
                "total_size_bytes": total_size,
                "indexed_columns": len(self._indexes),
            }


# ---------------------------------------------------------------------------
# Phase 23 — Priority 15: Incremental Materialized View Refresh
# ---------------------------------------------------------------------------


class DeltaStrategy(Enum):
    """Strategies for applying incremental deltas."""
    INSERT_ONLY = "INSERT_ONLY"
    FULL_DELTA = "FULL_DELTA"
    RECOMPUTE_IF_COMPLEX = "RECOMPUTE"


class ChangeType(Enum):
    """Types of tracked data changes."""
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"


@dataclass
class DeltaChange:
    """A single tracked change in a source table."""
    table: str
    change_type: ChangeType
    old_row: Optional[Dict[str, Any]]
    new_row: Optional[Dict[str, Any]]
    timestamp: datetime = field(default_factory=datetime.utcnow)
    seq: int = 0


@dataclass
class DeltaBuffer:
    """Buffer of accumulated delta changes for a materialized view."""
    view_name: str
    changes: List[DeltaChange] = field(default_factory=list)
    last_flush: Optional[datetime] = None
    total_changes_applied: int = 0

    @property
    def size(self) -> int:
        return len(self.changes)


class IncrementalRefreshManager:
    """Manager for incremental materialized view refresh.

    Instead of recomputing an entire view from scratch, tracks row-level
    changes to source tables and applies only the accumulated deltas.

    Opt-in and manual: nothing in the engine calls ``record_change`` yet.
    The caller must call it for every committed write to a source table and
    then call ``incremental_refresh``. Write the row and call
    ``record_change`` together while holding ``change_lock`` so a concurrent
    full refresh sees both or neither.

    Strategies:
        FULL_DELTA: applies INSERT, UPDATE and DELETE deltas.
        INSERT_ONLY: applies INSERT deltas only and discards UPDATE and
            DELETE deltas, so the view is append-only. It diverges from the
            source table once a row is updated or deleted.
        RECOMPUTE_IF_COMPLEX: falls back to a full refresh.
    Only ``SELECT * FROM <table>`` views take deltas; any other query
    always falls back to a full refresh.

    Every full refresh of a registered view (``refresh_view``, the
    auto-refresh in ``query_view``, or a fallback) drops, atomically and
    under ``change_lock``, the buffered changes recorded before its snapshot
    and keeps the ones recorded after it, so no delta is applied twice.

    Args:
        view_manager: The MaterializedViewManager that owns the views.
        default_strategy: Default delta strategy for new registrations.
        max_buffer_size: Max pending changes before auto-flush.
    """

    _COMPLEX_KEYWORDS: List[str] = [
        "JOIN", "UNION", "SUBQUERY", "HAVING", "DISTINCT",
        "GROUP BY", "WINDOW", "LATERAL", "EXCEPT", "INTERSECT",
    ]

    def __init__(self, view_manager: MaterializedViewManager,
                 default_strategy: DeltaStrategy = DeltaStrategy.FULL_DELTA,
                 max_buffer_size: int = 1000):
        self._view_manager = view_manager
        self._default_strategy = default_strategy
        self._max_buffer_size = max_buffer_size
        self._buffers: Dict[str, DeltaBuffer] = {}
        self._strategies: Dict[str, DeltaStrategy] = {}
        self._table_to_views: Dict[str, Set[str]] = {}
        self._lock = threading.RLock()
        self._refresh_serial = threading.Lock()
        self._seq = 0
        view_manager._refresh_observers.append(self)

    @property
    def change_lock(self) -> threading.RLock:
        """Lock to hold around a source write plus its record_change."""
        return self._lock

    @contextlib.contextmanager
    def full_refresh_scope(self, view_name: str):
        """Hold the buffer lock across a full-refresh snapshot.

        Yields a commit() callable; calling it after the refresh is
        published drops the changes recorded before the snapshot.
        """
        with self._lock:
            cut = self._seq

            def commit() -> None:
                self._drop_through(view_name, cut)
            yield commit

    def _drop_through(self, view_name: str, cut: int) -> None:
        """Drop buffered changes with seq <= cut (caller holds _lock)."""
        buf = self._buffers.get(view_name)
        if buf is None:
            return
        keep = [c for c in buf.changes if c.seq > cut]
        n = len(buf.changes) - len(keep)
        buf.changes = keep
        if n:
            buf.total_changes_applied += n
            buf.last_flush = datetime.utcnow()

    # -- registration ------------------------------------------------------

    def register_view(self, view_name: str,
                      strategy: Optional[DeltaStrategy] = None) -> None:
        """Register a materialized view for incremental tracking."""
        with self._lock:
            view = self._view_manager.get_view(view_name)
            if view is None:
                raise ValueError(f"View '{view_name}' does not exist")
            self._strategies[view_name] = strategy or self._default_strategy
            if view_name not in self._buffers:
                self._buffers[view_name] = DeltaBuffer(view_name=view_name)
            for table in view.definition.source_tables:
                self._table_to_views.setdefault(table, set()).add(view_name)

    def unregister_view(self, view_name: str) -> bool:
        """Unregister a view; discard pending deltas."""
        with self._lock:
            removed = view_name in self._buffers
            self._buffers.pop(view_name, None)
            self._strategies.pop(view_name, None)
            for views in self._table_to_views.values():
                views.discard(view_name)
            return removed

    # -- change tracking ---------------------------------------------------

    def record_change(self, table: str, change_type: ChangeType,
                      old_row: Optional[Dict[str, Any]],
                      new_row: Optional[Dict[str, Any]]) -> int:
        """Record a data change; returns number of view buffers affected."""
        with self._lock:
            affected = self._table_to_views.get(table, set())
            self._seq += 1
            change = DeltaChange(table=table, change_type=change_type,
                                 old_row=old_row, new_row=new_row,
                                 seq=self._seq)
            count = 0
            for vn in list(affected):
                buf = self._buffers.get(vn)
                if buf is None:
                    continue
                buf.changes.append(change)
                count += 1
                if buf.size > self._max_buffer_size:
                    self._auto_flush(vn)
            return count

    # -- incremental refresh -----------------------------------------------

    def incremental_refresh(self, view_name: str) -> Dict[str, Any]:
        """Apply accumulated deltas to a materialized view.

        Serialized per manager so two concurrent calls never apply the same
        pending changes twice.
        """
        with self._refresh_serial:
            return self._incremental_refresh(view_name)

    def _incremental_refresh(self, view_name: str) -> Dict[str, Any]:
        with self._lock:
            if view_name not in self._buffers:
                raise ValueError(f"View '{view_name}' is not registered")
            buf = self._buffers[view_name]
            strategy = self._strategies.get(view_name, self._default_strategy)
            view = self._view_manager.get_view(view_name)
            if view is None:
                return {"view_name": view_name, "strategy": strategy.value,
                        "changes_applied": 0, "fell_back_to_full": False,
                        "new_row_count": 0, "success": False,
                        "error": "View not found"}
            pending = list(buf.changes)
            if not pending:
                return {"view_name": view_name, "strategy": strategy.value,
                        "changes_applied": 0, "fell_back_to_full": False,
                        "new_row_count": view.row_count, "success": True,
                        "error": None}

        try:
            # Row-level deltas are only equivalent to a full refresh when the
            # view is the identity of one table (SELECT * FROM t). Anything
            # else (projection, filter, aggregate incl. MIN/MAX after delete,
            # GROUP BY, JOIN, ORDER BY/LIMIT) falls back to a full refresh.
            if not self._is_delta_safe(view):
                return self._full_recompute(view_name, pending)
            if strategy == DeltaStrategy.INSERT_ONLY:
                # Documented opt-in contract: UPDATE/DELETE deltas are dropped.
                return self._apply_insert_only(view_name, view, pending)
            return self._apply_full_delta(view_name, view, pending)
        except Exception as e:
            return {"view_name": view_name, "strategy": strategy.value,
                    "changes_applied": 0, "fell_back_to_full": False,
                    "new_row_count": view.row_count, "success": False,
                    "error": str(e)}

    # -- stats -------------------------------------------------------------

    def get_delta_stats(self, view_name: str) -> Dict[str, Any]:
        """Get delta buffer statistics for a view."""
        with self._lock:
            if view_name not in self._buffers:
                raise ValueError(f"View '{view_name}' is not registered")
            buf = self._buffers[view_name]
            strategy = self._strategies.get(view_name, self._default_strategy)
            inserts = sum(1 for c in buf.changes if c.change_type == ChangeType.INSERT)
            updates = sum(1 for c in buf.changes if c.change_type == ChangeType.UPDATE)
            deletes = sum(1 for c in buf.changes if c.change_type == ChangeType.DELETE)
            return {
                "view_name": view_name,
                "strategy": strategy.value,
                "pending_changes": buf.size,
                "inserts_pending": inserts,
                "updates_pending": updates,
                "deletes_pending": deletes,
                "total_changes_applied": buf.total_changes_applied,
                "last_flush": buf.last_flush.isoformat() if buf.last_flush else None,
                "buffer_utilization": buf.size / self._max_buffer_size,
            }

    # -- private helpers ---------------------------------------------------

    _IDENTITY_RE = re.compile(r"^\s*SELECT\s+\*\s+FROM\s+([A-Za-z_][A-Za-z0-9_]*)\s*;?\s*$",
                              re.IGNORECASE)

    def _is_delta_safe(self, view: MaterializedView) -> bool:
        m = self._IDENTITY_RE.match(view.definition.query)
        return bool(m) and list(view.definition.source_tables) == [m.group(1)] \
            and m.group(1) not in self._view_manager.list_views()

    def _still_pending(self, view_name: str,
                       changes: List[DeltaChange]) -> List[DeltaChange]:
        """Changes not yet absorbed by a concurrent full refresh."""
        buf = self._buffers.get(view_name)
        live = {c.seq for c in buf.changes} if buf is not None else set()
        return [c for c in changes if c.seq in live]

    def _consume(self, view_name: str, changes: List[DeltaChange]) -> None:
        """Drop exactly these changes by seq (later arrivals are kept)."""
        if changes:
            self._drop_through(view_name, max(c.seq for c in changes))

    def _publish(self, view: MaterializedView, data: List[Dict[str, Any]]) -> None:
        # All-or-nothing: if anything fails (e.g. an unhashable value in an
        # indexed column) the previous snapshot and its indexes are restored,
        # so the caller can keep the deltas without applying them twice.
        mgr = self._view_manager
        with mgr._lock:
            # AUD12-5: the same row cap as a full refresh. Nothing is
            # published, the deltas stay buffered and the error is recorded
            # on the view (old snapshot kept, like refresh_view).
            max_rows = mgr._max_rows
            if max_rows is not None and len(data) > max_rows:
                err = ViewRefreshLimitError(
                    view.definition.name, 'rows',
                    f"result exceeds the row cap of {max_rows}")
                view.last_error = str(err)
                view.last_exception = err
                raise err
            saved = (view.data, view.row_count, view.size_bytes,
                     view.refreshed_at, view.state)
            try:
                view.data = data
                view.row_count = len(data)
                view.size_bytes = mgr._estimate_size(data)
                view.refreshed_at = datetime.utcnow()
                view.state = ViewState.VALID
                mgr._rebuild_indexes(view)
            except BaseException:
                (view.data, view.row_count, view.size_bytes,
                 view.refreshed_at, view.state) = saved
                mgr._rebuild_indexes(view)
                raise
            mgr._mark_stale(mgr.dependents_of(view.definition.name))

    def _is_complex_query(self, query: str) -> bool:
        upper = query.upper()
        return any(kw in upper for kw in self._COMPLEX_KEYWORDS)

    def _apply_insert_only(self, view_name: str, view: MaterializedView,
                           changes: List[DeltaChange]) -> Dict[str, Any]:
        with self._lock:
            changes = self._still_pending(view_name, changes)
            data = list(view.data)
            applied = 0
            for c in changes:
                if c.change_type == ChangeType.INSERT and c.new_row:
                    data.append(dict(c.new_row))
                    applied += 1
            self._publish(view, data)
            self._consume(view_name, changes)
            return {"view_name": view_name, "strategy": DeltaStrategy.INSERT_ONLY.value,
                    "changes_applied": applied, "fell_back_to_full": False,
                    "new_row_count": view.row_count, "success": True, "error": None}

    def _apply_full_delta(self, view_name: str, view: MaterializedView,
                          changes: List[DeltaChange]) -> Dict[str, Any]:
        with self._lock:
            changes = self._still_pending(view_name, changes)
            data = list(view.data)
            applied = 0
            for c in changes:
                if c.change_type == ChangeType.INSERT and c.new_row:
                    data.append(dict(c.new_row))
                    applied += 1
                elif c.change_type == ChangeType.UPDATE and c.old_row and c.new_row:
                    idx = self._find_row(data, c.old_row)
                    if idx is not None:
                        data[idx] = dict(c.new_row)
                        applied += 1
                elif c.change_type == ChangeType.DELETE and c.old_row:
                    idx = self._find_row(data, c.old_row)
                    if idx is not None:
                        data.pop(idx)
                        applied += 1
            self._publish(view, data)
            self._consume(view_name, changes)
            return {"view_name": view_name, "strategy": DeltaStrategy.FULL_DELTA.value,
                    "changes_applied": applied, "fell_back_to_full": False,
                    "new_row_count": view.row_count, "success": True, "error": None}

    def _full_recompute(self, view_name: str,
                        changes: List[DeltaChange]) -> Dict[str, Any]:
        # refresh_view drops the absorbed changes itself (full_refresh_scope).
        try:
            success = self._view_manager.refresh_view(view_name, force=True)
        except ViewRefreshLimitError:
            success = False
        with self._lock:
            view = self._view_manager.get_view(view_name)
            row_count = view.row_count if view else 0
        return {"view_name": view_name,
                "strategy": DeltaStrategy.RECOMPUTE_IF_COMPLEX.value,
                "changes_applied": len(changes), "fell_back_to_full": True,
                "new_row_count": row_count, "success": success,
                "error": None if success else "Full recompute failed"}

    def _auto_flush(self, view_name: str) -> None:
        # refresh_view drops the absorbed changes itself (full_refresh_scope).
        # Release our lock first: refresh takes the view's refresh lock
        # before ours, so holding ours here would invert the lock order.
        # If the caller still holds change_lock (the documented write +
        # record_change pattern) the release below leaves it held, and
        # refreshing would wait on the refresh lock while a concurrent
        # refresh waits on ours: deadlock. Defer instead; the buffer keeps
        # every change and the next unlocked record_change (or
        # incremental_refresh) applies it.
        if view_name not in self._buffers:
            return
        self._lock.release()
        try:
            if self._lock._is_owned():
                return
            try:
                self._view_manager.refresh_view(view_name, force=True)
            except ViewRefreshLimitError:
                pass  # changes stay buffered; old snapshot kept
        finally:
            self._lock.acquire()

    @staticmethod
    def _find_row(data: List[Dict[str, Any]],
                  match: Dict[str, Any]) -> Optional[int]:
        for i, row in enumerate(data):
            if all(row.get(k) == v for k, v in match.items()):
                return i
        return None
