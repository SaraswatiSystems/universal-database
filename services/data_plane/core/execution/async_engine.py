# Async I/O Module for Database Engine
#
# Provides asyncio-compatible wrappers around the synchronous DatabaseEngine,
# an async connection pool, an async TCP server, and an async event bus.

import asyncio
import json
import logging
import struct
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# AsyncQueryExecutor
# ---------------------------------------------------------------------------

class AsyncQueryExecutor:
    """Wraps synchronous DatabaseEngine operations in asyncio-compatible interfaces.

    Uses a configurable ThreadPoolExecutor to offload CPU-bound / blocking
    database work so that the asyncio event loop is never blocked.

    Args:
        engine: A synchronous DatabaseEngine instance.
        max_workers: Maximum number of threads in the pool (default 4).
    """

    def __init__(self, engine: Any, max_workers: int = 4) -> None:
        self._engine = engine
        self._executor = ThreadPoolExecutor(max_workers=max_workers)

    # -- helpers ----------------------------------------------------------

    def _get_loop(self) -> asyncio.AbstractEventLoop:
        """Return the running event loop."""
        return asyncio.get_event_loop()

    async def _run(self, fn: Callable, *args: Any) -> Any:
        """Run *fn* in the thread-pool executor.

        Args:
            fn: Synchronous callable.
            *args: Positional arguments forwarded to *fn*.

        Returns:
            The return value of *fn*.
        """
        loop = self._get_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    # -- public API -------------------------------------------------------

    async def execute_query(self, query: str, params: Optional[Dict] = None) -> List[Dict]:
        """Execute a query string through the engine's query interface.

        Args:
            query: Query string (e.g. SQL).
            params: Optional parameter dict (reserved for future use).

        Returns:
            List of result dicts.
        """
        result = await self._run(self._engine.execute, query)
        if result is None:
            return []
        if isinstance(result, list):
            return result
        return [result] if isinstance(result, dict) else [{"result": result}]

    async def execute_many(self, queries: List[str]) -> List[Any]:
        """Execute multiple queries concurrently.

        Args:
            queries: List of query strings.

        Returns:
            List of results, one per query, in the same order.
        """
        tasks = [self.execute_query(q) for q in queries]
        return await asyncio.gather(*tasks)

    async def insert(self, table: str, record: Dict) -> bool:
        """Insert a record into *table*.

        Args:
            table: Target table name.
            record: Record data.

        Returns:
            True on success.
        """
        await self._run(self._engine.insert, table, record)
        return True

    async def select(self, table: str, conditions: Optional[Dict] = None) -> List[Dict]:
        """Select records from *table*.

        Args:
            table: Table name.
            conditions: Optional filter conditions dict.

        Returns:
            List of matching records.
        """
        result = await self._run(self._engine.select, table, conditions)
        return result if result is not None else []

    async def update(self, table: str, record: Dict, conditions: Dict) -> int:
        """Update records in *table* matching *conditions*.

        Args:
            table: Table name.
            record: Fields to update.
            conditions: Filter conditions.

        Returns:
            Number of updated records.
        """
        count = await self._run(self._engine.update, table, conditions, record)
        return count

    async def delete(self, table: str, conditions: Dict) -> int:
        """Delete records from *table* matching *conditions*.

        Args:
            table: Table name.
            conditions: Filter conditions.

        Returns:
            Number of deleted records.
        """
        count = await self._run(self._engine.delete, table, conditions)
        return count

    async def begin_transaction(self) -> str:
        """Begin a new transaction.

        Returns:
            Transaction ID string.
        """
        txn_id = await self._run(self._engine.begin_transaction)
        return txn_id

    async def commit_transaction(self, txn_id: str) -> bool:
        """Commit an open transaction.

        Args:
            txn_id: Transaction ID returned by begin_transaction.

        Returns:
            True on success.
        """
        await self._run(self._engine.commit_transaction, txn_id)
        return True

    async def rollback_transaction(self, txn_id: str) -> bool:
        """Roll back an open transaction.

        Args:
            txn_id: Transaction ID returned by begin_transaction.

        Returns:
            True on success.
        """
        await self._run(self._engine.rollback_transaction, txn_id)
        return True

    def shutdown(self) -> None:
        """Shut down the underlying thread pool.

        Should be called when the executor is no longer needed.
        """
        self._executor.shutdown(wait=False)


# ---------------------------------------------------------------------------
# AsyncConnection
# ---------------------------------------------------------------------------

class AsyncConnection:
    """Wraps a single DatabaseEngine instance for async use.

    Supports use as an async context manager::

        async with conn:
            await conn.execute("SELECT * FROM users")

    Args:
        engine: A synchronous DatabaseEngine instance.
        connection_id: Unique identifier for this connection.
        max_workers: Thread pool size for the underlying executor.
    """

    def __init__(self, engine: Any, connection_id: Optional[str] = None,
                 max_workers: int = 2) -> None:
        self._engine = engine
        self._id = connection_id or str(uuid.uuid4())
        self._executor = AsyncQueryExecutor(engine, max_workers=max_workers)
        self._closed = False
        self._created_at = time.monotonic()

    @property
    def id(self) -> str:
        """Unique connection identifier."""
        return self._id

    @property
    def closed(self) -> bool:
        """Whether this connection has been closed."""
        return self._closed

    @property
    def age(self) -> float:
        """Seconds since this connection was created."""
        return time.monotonic() - self._created_at

    async def execute(self, query: str) -> List[Dict]:
        """Execute a single query.

        Args:
            query: Query string.

        Returns:
            List of result dicts.

        Raises:
            RuntimeError: If the connection is closed.
        """
        if self._closed:
            raise RuntimeError("Connection is closed")
        return await self._executor.execute_query(query)

    async def execute_in_transaction(self, queries: List[str]) -> List[Any]:
        """Execute multiple queries inside a single transaction.

        All queries share one transaction.  If any query fails the
        transaction is rolled back and the exception is re-raised.

        Args:
            queries: List of query strings.

        Returns:
            List of results, one per query.

        Raises:
            RuntimeError: If the connection is closed.
        """
        if self._closed:
            raise RuntimeError("Connection is closed")

        txn_id = await self._executor.begin_transaction()
        results: List[Any] = []
        try:
            for q in queries:
                r = await self._executor.execute_query(q)
                results.append(r)
            await self._executor.commit_transaction(txn_id)
        except Exception:
            await self._executor.rollback_transaction(txn_id)
            raise
        return results

    async def close(self) -> None:
        """Close this connection and release resources."""
        if not self._closed:
            self._closed = True
            self._executor.shutdown()

    # -- context manager --------------------------------------------------

    async def __aenter__(self) -> "AsyncConnection":
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()


# ---------------------------------------------------------------------------
# AsyncConnectionPool
# ---------------------------------------------------------------------------

class AsyncConnectionPool:
    """Async connection pool with configurable min/max connections.

    Uses :class:`asyncio.Queue` to manage a pool of
    :class:`AsyncConnection` instances.

    Args:
        engine_factory: Callable that returns a new synchronous
            DatabaseEngine instance.
        min_connections: Minimum number of connections to keep alive.
        max_connections: Maximum number of connections in the pool.
        max_idle_seconds: Close idle connections older than this.
        cleanup_interval: Seconds between idle-cleanup sweeps.
    """

    def __init__(
        self,
        engine_factory: Callable[[], Any],
        min_connections: int = 2,
        max_connections: int = 10,
        max_idle_seconds: float = 300.0,
        cleanup_interval: float = 60.0,
    ) -> None:
        self._engine_factory = engine_factory
        self._min_connections = min_connections
        self._max_connections = max_connections
        self._max_idle_seconds = max_idle_seconds
        self._cleanup_interval = cleanup_interval

        self._pool: asyncio.Queue["AsyncConnection"] = asyncio.Queue(maxsize=max_connections)
        self._all_connections: Set[str] = set()
        self._size = 0
        self._closed = False
        self._cleanup_task: Optional[asyncio.Task] = None
        self._initialized = False

    async def _ensure_initialized(self) -> None:
        """Populate the pool with *min_connections* connections on first use."""
        if self._initialized:
            return
        self._initialized = True
        for _ in range(self._min_connections):
            conn = self._create_connection()
            await self._pool.put(conn)
        self._cleanup_task = asyncio.ensure_future(self._idle_cleanup_loop())

    def _create_connection(self) -> AsyncConnection:
        """Create a new AsyncConnection backed by a fresh engine."""
        engine = self._engine_factory()
        conn = AsyncConnection(engine)
        self._all_connections.add(conn.id)
        self._size += 1
        return conn

    async def _idle_cleanup_loop(self) -> None:
        """Background task that periodically closes idle connections."""
        while not self._closed:
            try:
                await asyncio.sleep(self._cleanup_interval)
                await self._cleanup_idle()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in idle cleanup loop")

    async def _cleanup_idle(self) -> None:
        """Close connections that have been idle beyond the threshold."""
        to_requeue: List[AsyncConnection] = []
        cleaned = 0

        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
            except asyncio.QueueEmpty:
                break

            if conn.age > self._max_idle_seconds and self._size > self._min_connections:
                await conn.close()
                self._all_connections.discard(conn.id)
                self._size -= 1
                cleaned += 1
            else:
                to_requeue.append(conn)

        for conn in to_requeue:
            await self._pool.put(conn)

        if cleaned:
            logger.debug("Cleaned up %d idle connections", cleaned)

    # -- public API -------------------------------------------------------

    async def acquire(self) -> AsyncConnection:
        """Acquire a connection from the pool.

        If no idle connections are available and the pool has capacity,
        a new connection is created.  Otherwise this call awaits until
        one becomes available.

        Returns:
            An AsyncConnection instance.

        Raises:
            RuntimeError: If the pool has been closed.
        """
        if self._closed:
            raise RuntimeError("Connection pool is closed")

        await self._ensure_initialized()

        # Try to get an existing connection without waiting.
        try:
            conn = self._pool.get_nowait()
            if conn.closed:
                self._all_connections.discard(conn.id)
                self._size -= 1
                return await self.acquire()
            return conn
        except asyncio.QueueEmpty:
            pass

        # Create a new one if capacity allows.
        if self._size < self._max_connections:
            return self._create_connection()

        # Wait for a connection to be released.
        conn = await self._pool.get()
        if conn.closed:
            self._all_connections.discard(conn.id)
            self._size -= 1
            return await self.acquire()
        return conn

    async def release(self, conn: AsyncConnection) -> None:
        """Return a connection to the pool.

        If the connection is closed it is discarded.

        Args:
            conn: The AsyncConnection to release.
        """
        if conn.closed:
            self._all_connections.discard(conn.id)
            self._size -= 1
            return

        if self._closed:
            await conn.close()
            return

        await self._pool.put(conn)

    async def close_all(self) -> None:
        """Close every connection and stop the background cleanup task."""
        self._closed = True

        if self._cleanup_task is not None:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass

        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
                await conn.close()
            except asyncio.QueueEmpty:
                break

        self._all_connections.clear()
        self._size = 0

    async def health_check(self) -> Dict[str, Any]:
        """Return health / status information about the pool.

        Returns:
            Dict with keys: total, idle, min, max, closed.
        """
        return {
            "total": self._size,
            "idle": self._pool.qsize(),
            "min": self._min_connections,
            "max": self._max_connections,
            "closed": self._closed,
        }

    # -- context-manager helper -------------------------------------------

    def connection(self) -> "_PoolConnectionContext":
        """Return an async context manager that acquires and releases a connection.

        Usage::

            async with pool.connection() as conn:
                await conn.execute("SELECT ...")
        """
        return _PoolConnectionContext(self)


class _PoolConnectionContext:
    """Async context manager returned by :meth:`AsyncConnectionPool.connection`."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool
        self._conn: Optional[AsyncConnection] = None

    async def __aenter__(self) -> AsyncConnection:
        self._conn = await self._pool.acquire()
        return self._conn

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._conn is not None:
            await self._pool.release(self._conn)
            self._conn = None


# ---------------------------------------------------------------------------
# AsyncServer
# ---------------------------------------------------------------------------

class AsyncServer:
    """asyncio-based TCP server for the database.

    Uses ``asyncio.start_server`` with a framed JSON protocol:
    each message is a 4-byte big-endian length prefix followed by a
    JSON payload of that length.

    Request format::

        {
            "action": "insert" | "select" | "update" | "delete" | "execute" |
                      "begin_transaction" | "commit" | "rollback" |
                      "create_table" | "ping",
            "table": "...",       // for CRUD actions
            "record": {...},      // for insert / update
            "conditions": {...},  // for select / update / delete
            "query": "...",       // for execute
            "txn_id": "...",      // for commit / rollback
            "schema": {...}       // for create_table
        }

    Response format::

        {"status": "ok", "data": ...}
        {"status": "error", "message": "..."}

    Args:
        engine: A synchronous DatabaseEngine instance.
        max_workers: Thread pool size for offloading work.
    """

    _HEADER_SIZE = 4  # 4-byte big-endian length prefix

    def __init__(self, engine: Any, max_workers: int = 4) -> None:
        self._engine = engine
        self._executor = AsyncQueryExecutor(engine, max_workers=max_workers)
        self._server: Optional[asyncio.AbstractServer] = None
        self._clients: Set[asyncio.Task] = set()
        self._running = False

    async def start(self, host: str = "127.0.0.1", port: int = 7878) -> None:
        """Start listening for TCP connections.

        Args:
            host: Bind address.
            port: Bind port.
        """
        self._server = await asyncio.start_server(
            self.handle_client, host, port
        )
        self._running = True
        logger.info("AsyncServer listening on %s:%d", host, port)

    async def stop(self) -> None:
        """Gracefully shut down the server.

        Cancels all active client tasks and closes the listening socket.
        """
        self._running = False

        # Cancel client tasks
        for task in list(self._clients):
            task.cancel()
        if self._clients:
            await asyncio.gather(*self._clients, return_exceptions=True)
        self._clients.clear()

        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        self._executor.shutdown()
        logger.info("AsyncServer stopped")

    # -- networking helpers -----------------------------------------------

    async def _read_message(self, reader: asyncio.StreamReader) -> Optional[Dict]:
        """Read a length-prefixed JSON message from *reader*.

        Returns:
            Parsed dict, or None on EOF / malformed input.
        """
        header = await reader.readexactly(self._HEADER_SIZE)
        length = struct.unpack("!I", header)[0]
        if length == 0 or length > 10 * 1024 * 1024:  # 10 MB cap
            return None
        payload = await reader.readexactly(length)
        return json.loads(payload.decode("utf-8"))

    @staticmethod
    def _write_message(writer: asyncio.StreamWriter, data: Dict) -> None:
        """Write a length-prefixed JSON message to *writer*.

        Args:
            writer: The stream writer.
            data: Dict to serialize and send.
        """
        payload = json.dumps(data).encode("utf-8")
        header = struct.pack("!I", len(payload))
        writer.write(header + payload)

    # -- client handling --------------------------------------------------

    async def handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Handle a single client connection.

        Reads framed JSON requests in a loop and dispatches to the
        appropriate engine method.

        Args:
            reader: asyncio StreamReader for the client.
            writer: asyncio StreamWriter for the client.
        """
        task = asyncio.current_task()
        if task is not None:
            self._clients.add(task)

        peer = writer.get_extra_info("peername")
        logger.debug("Client connected: %s", peer)

        try:
            while self._running:
                try:
                    request = await self._read_message(reader)
                except (asyncio.IncompleteReadError, ConnectionError):
                    break

                if request is None:
                    break

                response = await self._dispatch(request)
                self._write_message(writer, response)
                await writer.drain()
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Error handling client %s", peer)
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
            if task is not None:
                self._clients.discard(task)
            logger.debug("Client disconnected: %s", peer)

    async def _dispatch(self, request: Dict) -> Dict[str, Any]:
        """Route a request to the matching engine method.

        Args:
            request: Parsed request dict.

        Returns:
            Response dict with "status" and optionally "data" or "message".
        """
        action = request.get("action", "")
        try:
            if action == "ping":
                return {"status": "ok", "data": "pong"}

            elif action == "create_table":
                table = request["table"]
                schema_raw = request["schema"]
                # Convert string type names to actual types
                type_map = {
                    "int": int, "float": float, "str": str,
                    "bool": bool, "bytes": bytes, "list": list,
                    "dict": dict,
                }
                schema = {
                    k: type_map.get(v, str) for k, v in schema_raw.items()
                }
                loop = asyncio.get_event_loop()
                await loop.run_in_executor(
                    self._executor._executor,
                    self._engine.create_table, table, schema,
                )
                return {"status": "ok", "data": True}

            elif action == "insert":
                ok = await self._executor.insert(
                    request["table"], request["record"]
                )
                return {"status": "ok", "data": ok}

            elif action == "select":
                rows = await self._executor.select(
                    request["table"], request.get("conditions")
                )
                return {"status": "ok", "data": rows}

            elif action == "update":
                count = await self._executor.update(
                    request["table"], request["record"],
                    request["conditions"],
                )
                return {"status": "ok", "data": count}

            elif action == "delete":
                count = await self._executor.delete(
                    request["table"], request["conditions"],
                )
                return {"status": "ok", "data": count}

            elif action == "execute":
                rows = await self._executor.execute_query(request["query"])
                return {"status": "ok", "data": rows}

            elif action == "begin_transaction":
                txn_id = await self._executor.begin_transaction()
                return {"status": "ok", "data": txn_id}

            elif action == "commit":
                ok = await self._executor.commit_transaction(request["txn_id"])
                return {"status": "ok", "data": ok}

            elif action == "rollback":
                ok = await self._executor.rollback_transaction(request["txn_id"])
                return {"status": "ok", "data": ok}

            else:
                return {"status": "error", "message": f"Unknown action: {action}"}

        except Exception as e:
            logger.exception("Dispatch error for action=%s", action)
            return {"status": "error", "message": str(e)}


# ---------------------------------------------------------------------------
# AsyncEventBus
# ---------------------------------------------------------------------------

class AsyncEventBus:
    """Async pub/sub event bus for database events (CDC, triggers, etc.).

    Each subscriber gets its own :class:`asyncio.Queue`.  A background
    dispatch task drains an internal queue and fans out events to
    matching subscribers.

    Usage::

        bus = AsyncEventBus()
        await bus.start()

        sub_id = await bus.subscribe("row.inserted", my_callback)
        await bus.publish("row.inserted", {"table": "users", "record": {...}})

        await bus.unsubscribe(sub_id)
        await bus.stop()
    """

    def __init__(self, max_queue_size: int = 1000) -> None:
        self._max_queue_size = max_queue_size
        # event_type -> {subscription_id: (callback, queue)}
        self._subscribers: Dict[str, Dict[str, tuple]] = {}
        self._dispatch_queue: asyncio.Queue = asyncio.Queue(maxsize=max_queue_size)
        self._dispatch_task: Optional[asyncio.Task] = None
        self._running = False

    async def start(self) -> None:
        """Start the background dispatch task."""
        if self._running:
            return
        self._running = True
        self._dispatch_task = asyncio.ensure_future(self._dispatch_loop())

    async def stop(self) -> None:
        """Stop the dispatch task and drain remaining events."""
        self._running = False
        if self._dispatch_task is not None:
            self._dispatch_task.cancel()
            try:
                await self._dispatch_task
            except asyncio.CancelledError:
                pass
            self._dispatch_task = None

    async def publish(self, event_type: str, data: Dict) -> None:
        """Publish an event to all matching subscribers.

        Args:
            event_type: Event type string (e.g. "row.inserted").
            data: Arbitrary event payload.
        """
        await self._dispatch_queue.put((event_type, data, time.time()))

    async def subscribe(
        self, event_type: str, callback: Callable
    ) -> str:
        """Register a callback for *event_type*.

        The callback should be an async function accepting two positional
        arguments: ``(event_type: str, data: Dict)``.

        Args:
            event_type: Event type to listen for.
            callback: Async callable ``(event_type, data) -> None``.

        Returns:
            A subscription ID that can be passed to :meth:`unsubscribe`.
        """
        sub_id = str(uuid.uuid4())
        queue: asyncio.Queue = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers.setdefault(event_type, {})[sub_id] = (callback, queue)
        return sub_id

    async def unsubscribe(self, subscription_id: str) -> None:
        """Remove a subscription.

        Args:
            subscription_id: ID returned by :meth:`subscribe`.
        """
        for event_type, subs in list(self._subscribers.items()):
            if subscription_id in subs:
                del subs[subscription_id]
                if not subs:
                    del self._subscribers[event_type]
                return

    # -- internals --------------------------------------------------------

    async def _dispatch_loop(self) -> None:
        """Background coroutine that delivers events to subscribers."""
        while self._running:
            try:
                event_type, data, timestamp = await asyncio.wait_for(
                    self._dispatch_queue.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            subs = self._subscribers.get(event_type, {})
            for _sub_id, (callback, queue) in list(subs.items()):
                try:
                    await queue.put((event_type, data, timestamp))
                    # Fire-and-forget the callback; shield it so one
                    # failing subscriber doesn't break others.
                    asyncio.ensure_future(self._invoke(callback, event_type, data))
                except asyncio.QueueFull:
                    logger.warning(
                        "Subscriber %s queue full; dropping event %s",
                        _sub_id, event_type,
                    )

    @staticmethod
    async def _invoke(callback: Callable, event_type: str, data: Dict) -> None:
        """Invoke a subscriber callback, catching and logging errors."""
        try:
            result = callback(event_type, data)
            if asyncio.iscoroutine(result):
                await result
        except Exception:
            logger.exception(
                "Subscriber callback error for event %s", event_type
            )
