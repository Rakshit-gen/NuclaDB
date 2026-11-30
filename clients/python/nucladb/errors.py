"""Errors raised by Client and RestClient.

Every error the server returns is a NucladbError, or one of the
subclasses below, so callers can catch the case they handle:

    try:
        db.insert("1", vector)
    except nucladb.QuotaExceeded:
        ...
"""

from __future__ import annotations


class NucladbError(Exception):
    """A call the server refused or couldn't answer.

    code is the gRPC status name, such as "NOT_FOUND"; message is the
    server's explanation; status is the HTTP status for RestClient calls
    and None for Client calls. batch_outcome contains any batch outcome
    returned by the REST API.
    """

    def __init__(self, code: str, message: str, status: int | None = None):
        super().__init__(f"{code}: {message}" if status is None else f"HTTP {status} {code}: {message}")
        self.code = code
        self.message = message
        self.status = status
        self.batch_outcome: dict[str, str] | None = None


class InvalidArgument(NucladbError):
    """The request is malformed: a wrong vector length, a bad filter, an unknown field."""


class NotFound(NucladbError):
    """The tenant or vector doesn't exist."""


class AlreadyExists(NucladbError):
    """A tenant with that id already exists."""


class Unauthenticated(NucladbError):
    """The server needs an API key and got none, or an unknown or expired one."""


class PermissionDenied(NucladbError):
    """The API key doesn't cover this tenant or operation."""


class FailedPrecondition(NucladbError):
    """The tenant can't take this request in its current state; retrying won't help."""


class QuotaExceeded(FailedPrecondition):
    """The tenant is at its max_vectors; delete vectors or raise the quota."""


class RateLimited(NucladbError):
    """The tenant is over its max_qps; retrying after a moment will work."""


class Unavailable(NucladbError):
    """The server, or the part of a cluster holding the data, can't be reached.

    For a write, the outcome is unknown: it may or may not have been
    applied. Check the outcome before retrying.
    """


_BY_CODE = {
    "INVALID_ARGUMENT": InvalidArgument,
    "NOT_FOUND": NotFound,
    "ALREADY_EXISTS": AlreadyExists,
    "UNAUTHENTICATED": Unauthenticated,
    "PERMISSION_DENIED": PermissionDenied,
    "FAILED_PRECONDITION": FailedPrecondition,
    "RESOURCE_EXHAUSTED": RateLimited,
    "UNAVAILABLE": Unavailable,
}


def error_for(code: str, message: str, status: int | None = None) -> NucladbError:
    """The NucladbError subclass for a gRPC status name."""
    cls = _BY_CODE.get(code, NucladbError)
    if cls is FailedPrecondition and "quota" in message:
        cls = QuotaExceeded
    return cls(code, message, status)


# Before 0.3, RestClient raised RestError; it is the same class now.
RestError = NucladbError
