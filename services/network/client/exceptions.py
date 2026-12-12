"""
DB-API 2.0 Exceptions - Phase 15

Standard exception hierarchy for database drivers.
"""


class Warning(Exception):
    """
    Exception raised for important warnings.

    For example, if data is truncated during insert.
    """
    pass


class Error(Exception):
    """
    Base exception for all database errors.

    All other database exceptions derive from this.
    """
    pass


class InterfaceError(Error):
    """
    Exception raised for errors related to the database interface.

    Raised when there is an error with the database module itself,
    not with the database. For example, if a cursor is used after
    being closed.
    """
    pass


class DatabaseError(Error):
    """
    Exception raised for errors related to the database.

    Base class for database-specific errors.
    """
    pass


class DataError(DatabaseError):
    """
    Exception raised for errors due to problems with the processed data.

    For example, division by zero, numeric value out of range, etc.
    """
    pass


class OperationalError(DatabaseError):
    """
    Exception raised for errors related to database operation.

    Errors not necessarily under the programmer's control, such as
    connection problems, memory allocation errors, etc.
    """
    pass


class IntegrityError(DatabaseError):
    """
    Exception raised when the relational integrity is affected.

    For example, a foreign key check fails, duplicate key, etc.
    """
    pass


class InternalError(DatabaseError):
    """
    Exception raised when the database encounters an internal error.

    For example, the cursor is not valid anymore, transaction out of sync, etc.
    """
    pass


class ProgrammingError(DatabaseError):
    """
    Exception raised for programming errors.

    For example, table not found, syntax error in SQL, wrong number
    of parameters, etc.
    """
    pass


class NotSupportedError(DatabaseError):
    """
    Exception raised for features not supported by the database.

    For example, calling rollback() on a connection that does not
    support transactions.
    """
    pass


class TriggerAbortError(OperationalError):
    """
    Exception raised when a trigger aborts the statement (e.g. PL/SQL RAISE)
    or trigger recursion exceeds its limit.
    """
    pass


class AuthenticationError(OperationalError):
    """Login failed: bad credentials, SCRAM protocol error, or bad server signature."""
    pass


class QueryTimeoutError(OperationalError):
    """A statement ran past its server-side deadline (nothing written)."""
    pass


class PermissionDeniedError(DatabaseError):
    """A security policy (RLS, ACL, txn ownership) refused the request."""
    pass


# Wire error_code -> exception class. Missing/unknown codes -> DatabaseError.
_ERROR_CODE_MAP = {
    "INTEGRITY": IntegrityError,
    "TRIGGER_ABORT": TriggerAbortError,
    "PROGRAMMING": ProgrammingError,
    "OPERATIONAL": OperationalError,
    "INTERNAL": InternalError,
    "DATA": DataError,
    "QUERY_TIMEOUT": QueryTimeoutError,
    "PERMISSION": PermissionDeniedError,
    "scram_unknown_user_or_proof": AuthenticationError,
    "scram_nonce_mismatch": AuthenticationError,
    "scram_protocol": AuthenticationError,
    "plaintext_auth_disabled": AuthenticationError,
    "protocol_error": ProgrammingError,  # AUD11: malformed/refused frame or re-auth
    "prepared_limit": OperationalError,  # AUD11-5 prepared-statement cap
    "auth_failed": AuthenticationError,
}


def error_from_response(response: object, default: str = "Query failed") -> DatabaseError:
    """
    Build the typed DB-API exception for a failed server response.

    Args:
        response: Message with ``error_message`` and optional ``error_code``.
        default: Message used when the server sent none.

    Returns:
        DatabaseError subclass instance (DatabaseError if code missing/unknown).
    """
    code = getattr(response, "error_code", "") or ""
    message = getattr(response, "error_message", "") or default
    exc = _ERROR_CODE_MAP.get(code, DatabaseError)(message)
    exc.error_code = code or None
    return exc
