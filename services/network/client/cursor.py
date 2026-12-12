"""
DB-API 2.0 Cursor - Phase 15

Cursor implementation for executing queries.
"""

from typing import Any, Dict, List, Optional, Tuple, Sequence, Union
import itertools

from .exceptions import (
    ProgrammingError,
    InterfaceError,
    DatabaseError,
    Error
)


class Cursor:
    """
    DB-API 2.0 compliant cursor.

    Used to execute queries and fetch results.
    """

    # Type codes for description
    STRING = 1
    BINARY = 2
    NUMBER = 3
    DATETIME = 4
    ROWID = 5

    def __init__(self, connection: 'Connection'):
        self._connection = connection
        self._closed = False

        # Result state
        self._description: Optional[List[Tuple]] = None
        self._rowcount = -1
        self._rows: List[Tuple] = []
        self._row_index = 0
        self._lastrowid: Optional[int] = None
        # Streamed result: _rows holds only the current batch.
        self._stream: Any = None
        self._stream_received = 0
        self._columns: List[str] = []
        self.peak_buffered_rows = 0
        # NETC-7: True only after an execute that produced a result set.
        self._has_result = False

        # Execution state
        self._arraysize = 1
        self._messages: List[Tuple[str, str]] = []

    @property
    def description(self) -> Optional[List[Tuple]]:
        """
        Sequence of 7-item sequences describing result columns.

        Each sequence contains:
        (name, type_code, display_size, internal_size, precision, scale, null_ok)
        """
        return self._description

    @property
    def rowcount(self) -> int:
        """
        Number of rows affected by last operation.

        -1 if not applicable or unknown.
        """
        return self._rowcount

    @property
    def lastrowid(self) -> Optional[int]:
        """Row ID of last inserted row."""
        return self._lastrowid

    @property
    def arraysize(self) -> int:
        """Number of rows to fetch at a time with fetchmany()."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        if value < 1:
            raise ProgrammingError("arraysize must be >= 1")
        self._arraysize = value

    @property
    def messages(self) -> List[Tuple[str, str]]:
        """List of (exception_class, message) tuples."""
        return self._messages

    def close(self) -> None:
        """Close the cursor.

        An unfinished streamed result is abandoned: its remaining frames are
        discarded (never buffered) before the connection's next request.
        """
        self._abandon_stream()
        self._closed = True
        self._rows = []
        self._description = None
        self._has_result = False

    def _abandon_stream(self) -> None:
        """Drop the current streamed result, if any (NETC-5)."""
        stream, self._stream = self._stream, None
        if stream is not None and hasattr(stream, 'abandon'):
            stream.abandon()

    def _reset_result(self) -> None:
        """Clear result state before a new execute."""
        self._abandon_stream()
        self._rows = []
        self._row_index = 0
        self.peak_buffered_rows = 0
        self._description = None
        self._columns = []
        self._rowcount = -1
        self._lastrowid = None
        self._has_result = False

    def _apply_result(self, result: Any) -> None:
        """Install a driver result: stream, row list, dict or count."""
        if hasattr(result, 'next_batch'):
            # Chunked result: buffer one batch at a time
            self._set_result_from_dicts(result.first_rows,
                                        getattr(result, 'columns', None))
            self._stream = result
            self._rowcount = result.row_count
            self._stream_received = len(result.first_rows)
        elif isinstance(result, list):
            # SELECT result - list of dicts (may be empty)
            self._set_result_from_dicts(result, getattr(result, 'columns', None))
        elif isinstance(result, dict):
            # Single row or metadata
            if 'affected_rows' in result:
                self._rowcount = result['affected_rows']
            elif 'lastrowid' in result:
                self._lastrowid = result['lastrowid']
                self._rowcount = 1
            else:
                self._set_result_from_dicts([result])
        elif isinstance(result, int):
            self._rowcount = result

    def _check_result(self) -> None:
        """DB-API: fetching without a result set is a ProgrammingError."""
        if not self._has_result:
            raise ProgrammingError("no result set")

    def _check_closed(self) -> None:
        """Raise error if cursor is closed."""
        if self._closed:
            raise InterfaceError("Cursor is closed")

    def execute(
        self,
        operation: str,
        parameters: Optional[Union[Sequence, Dict]] = None,
        timeout_s: Optional[float] = None
    ) -> 'Cursor':
        """
        Execute a database operation.

        Args:
            operation: SQL query or command
            parameters: Query parameters (sequence or mapping)
            timeout_s: Optional per-request deadline in seconds; validated by
                the server (finite, 0 < t <= MAX_QUERY_TIMEOUT_S). A timeout
                raises QueryTimeoutError. Applied only if the engine supports it.

        Returns:
            Self for method chaining
        """
        self._check_closed()
        self._messages = []
        self._reset_result()

        # Format parameters
        params_dict = {}
        if parameters:
            if isinstance(parameters, dict):
                params_dict = parameters
            else:
                # Convert sequence to named params
                for i, val in enumerate(parameters):
                    params_dict[str(i)] = val
                # Replace ? with :0, :1, etc.
                operation = self._convert_positional_params(operation)

        try:
            if timeout_s is None:
                result = self._connection._execute_query(operation, params_dict)
            else:
                result = self._connection._execute_query(
                    operation, params_dict, timeout_s=timeout_s)
            self._apply_result(result)

        except Exception as e:
            self._messages.append((type(e).__name__, str(e)))
            if isinstance(e, Error):
                raise  # already a typed DB-API error
            raise DatabaseError(str(e)) from e

        return self

    def execute_prepared(
        self,
        statement_id: str,
        parameters: Optional[Dict[str, Any]] = None,
        timeout_s: Optional[float] = None
    ) -> 'Cursor':
        """
        Execute a statement prepared with ``connection.prepare()``.

        Args:
            statement_id: Statement ID from ``prepare()``
            parameters: Named parameter values
            timeout_s: Optional per-request deadline in seconds (NET-4);
                validated by the server like ``execute``. A timeout raises
                QueryTimeoutError. Applied only if the engine supports it.

        Returns:
            Self for method chaining
        """
        self._check_closed()
        self._messages = []
        self._reset_result()
        conn = self._connection
        try:
            if hasattr(conn, '_execute_prepared'):
                # Streams results larger than fetch_size (NETC-7).
                result = conn._execute_prepared(statement_id, parameters,
                                                timeout_s=timeout_s)
            elif timeout_s is None:
                result = conn.execute_prepared(statement_id, parameters)
            else:
                result = conn.execute_prepared(
                    statement_id, parameters, timeout_s=timeout_s)
            self._apply_result(result)
        except Exception as e:
            self._messages.append((type(e).__name__, str(e)))
            if isinstance(e, Error):
                raise
            raise DatabaseError(str(e)) from e
        return self

    def _convert_positional_params(self, query: str) -> str:
        """Convert ? placeholders to :N named params."""
        result = []
        i = 0
        param_num = 0
        in_string = False
        string_char = None

        while i < len(query):
            char = query[i]

            # Track string literals
            if char in ('"', "'") and (i == 0 or query[i-1] != '\\'):
                if not in_string:
                    in_string = True
                    string_char = char
                elif char == string_char:
                    in_string = False

            # Replace ? outside strings
            if char == '?' and not in_string:
                result.append(f":{param_num}")
                param_num += 1
            else:
                result.append(char)

            i += 1

        return ''.join(result)

    def _set_result_from_dicts(self, rows: List[Dict[str, Any]],
                               columns: Optional[List[str]] = None) -> None:
        """Set a result set from row dicts.

        ``columns`` are the server's column names (NETC-6); without them the
        first row's keys are used. An empty SELECT is still a result set: its
        description lists the server's columns ([] if it sent none). The
        server sends no column types, so type_code stays STRING.
        """
        self._has_result = True
        columns = list(columns) if columns else (
            list(rows[0].keys()) if rows else [])
        self._columns = columns
        self._description = [
            (col, self.STRING, None, None, None, None, True)
            for col in columns
        ]
        if not rows:
            self._rows = []
            self._rowcount = 0
            return

        # Convert dicts to tuples
        self._rows = [
            tuple(row.get(col) for col in columns)
            for row in rows
        ]
        self._rowcount = len(self._rows)
        self.peak_buffered_rows = max(self.peak_buffered_rows, len(self._rows))

    def _refill(self) -> bool:
        """Replace the exhausted buffer with the next streamed batch.

        Returns:
            True if new rows are buffered.
        """
        while self._stream is not None and self._row_index >= len(self._rows):
            try:
                batch = self._stream.next_batch()
            except Exception:
                self._stream = None
                raise
            self._stream_received += len(batch)
            if self._stream.done:
                self._stream = None
                if self._stream_received < self._rowcount:
                    # Never hand back fewer rows than rowcount silently.
                    raise InterfaceError(
                        f"Result stream ended after {self._stream_received} "
                        f"of {self._rowcount} rows")
            if batch:
                cols = self._columns or list(batch[0].keys())
                self._rows = [tuple(r.get(c) for c in cols) for r in batch]
                self._row_index = 0
                self.peak_buffered_rows = max(self.peak_buffered_rows, len(self._rows))
        return self._row_index < len(self._rows)

    def executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Union[Sequence, Dict]]
    ) -> 'Cursor':
        """
        Execute operation multiple times with different parameters.

        Args:
            operation: SQL query template
            seq_of_parameters: Sequence of parameter sets

        Returns:
            Self for method chaining
        """
        self._check_closed()

        # NETC-10: in autocommit with no open txn, wrap the batch in one
        # BEGIN/COMMIT so it is all-or-nothing; ROLLBACK on any error.
        # DB-API common practice: executemany is for DML only.
        from .driver import leading_keywords
        kw = leading_keywords(operation, 1)
        if kw and kw[0] in ("SELECT", "WITH", "SHOW", "DESCRIBE", "EXPLAIN",
                            "VALUES", "BEGIN", "START", "COMMIT", "ROLLBACK",
                            "END", "SAVEPOINT", "RELEASE"):
            raise ProgrammingError(
                "executemany() does not accept queries that return rows "
                "or transaction-control statements")
        conn = self._connection
        own_txn = (getattr(conn, '_autocommit', False)
                   and not getattr(conn, '_in_transaction', True))
        if own_txn:
            conn._begin_transaction()
        total_affected = 0
        try:
            for params in seq_of_parameters:
                self.execute(operation, params)
                if self._description is not None:
                    raise ProgrammingError(
                        "executemany() does not accept queries that return rows")
                if self._rowcount > 0:
                    total_affected += self._rowcount
            if own_txn:
                conn.commit()
        except BaseException:
            if own_txn and conn._in_transaction:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise

        self._rowcount = total_affected
        return self

    def fetchone(self) -> Optional[Tuple]:
        """
        Fetch next row of result set.

        Returns:
            Single row as tuple, or None if no more rows
        """
        self._check_closed()
        self._check_result()

        if self._row_index >= len(self._rows) and not self._refill():
            return None

        row = self._rows[self._row_index]
        self._row_index += 1
        return row

    def fetchmany(self, size: Optional[int] = None) -> List[Tuple]:
        """
        Fetch next set of rows.

        Args:
            size: Number of rows to fetch (default: arraysize)

        Returns:
            List of rows as tuples
        """
        self._check_closed()
        self._check_result()

        if size is None:
            size = self._arraysize

        rows: List[Tuple] = []
        while len(rows) < size and (self._row_index < len(self._rows) or self._refill()):
            take = self._rows[self._row_index:self._row_index + size - len(rows)]
            self._row_index += len(take)
            rows.extend(take)
        return rows

    def fetchall(self) -> List[Tuple]:
        """
        Fetch all remaining rows.

        Returns:
            List of all remaining rows as tuples
        """
        self._check_closed()
        self._check_result()

        rows = self._rows[self._row_index:]
        self._row_index = len(self._rows)
        while self._refill():
            rows.extend(self._rows)
            self._row_index = len(self._rows)
        return rows

    def scroll(self, value: int, mode: str = 'relative') -> None:
        """
        Scroll cursor to a new position.

        Args:
            value: Position value
            mode: 'relative' or 'absolute'
        """
        self._check_closed()

        if mode == 'relative':
            new_pos = self._row_index + value
        elif mode == 'absolute':
            new_pos = value
        else:
            raise ProgrammingError(f"Invalid scroll mode: {mode}")

        if new_pos < 0 or new_pos > len(self._rows):
            raise ProgrammingError("Scroll position out of range")

        self._row_index = new_pos

    def setinputsizes(self, sizes: Sequence) -> None:
        """Set input parameter sizes (no-op for this driver)."""
        pass

    def setoutputsize(self, size: int, column: Optional[int] = None) -> None:
        """Set output buffer size (no-op for this driver)."""
        pass

    def callproc(
        self,
        procname: str,
        parameters: Optional[Sequence] = None
    ) -> Sequence:
        """
        Call a stored procedure.

        Args:
            procname: Procedure name
            parameters: Input parameters

        Returns:
            Modified parameters (with OUT values)
        """
        self._check_closed()

        params = list(parameters) if parameters else []

        # Build CALL statement
        placeholders = ", ".join(f":{i}" for i in range(len(params)))
        query = f"CALL {procname}({placeholders})"

        self.execute(query, params)
        return tuple(params)

    def nextset(self) -> Optional[bool]:
        """
        Skip to next result set (not supported).

        Returns:
            None (single result set only)
        """
        return None

    def __iter__(self):
        """Iterate over result rows."""
        return self

    def __next__(self) -> Tuple:
        """Get next row or raise StopIteration."""
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self) -> 'Cursor':
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
