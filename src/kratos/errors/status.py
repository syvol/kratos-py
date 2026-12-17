"""HTTP <-> gRPC status code conversion matching go-kratos/transport/http/status."""

from __future__ import annotations

from typing import Any

# Non-standard HTTP status code defined by nginx (https://httpstatus.in/499/)
CLIENT_CLOSED = 499

# Standard gRPC status code integers (google.rpc.Code)
GRPC_OK = 0
GRPC_CANCELLED = 1
GRPC_UNKNOWN = 2
GRPC_INVALID_ARGUMENT = 3
GRPC_DEADLINE_EXCEEDED = 4
GRPC_NOT_FOUND = 5
GRPC_ALREADY_EXISTS = 6
GRPC_PERMISSION_DENIED = 7
GRPC_RESOURCE_EXHAUSTED = 8
GRPC_FAILED_PRECONDITION = 9
GRPC_ABORTED = 10
GRPC_OUT_OF_RANGE = 11
GRPC_UNIMPLEMENTED = 12
GRPC_INTERNAL = 13
GRPC_UNAVAILABLE = 14
GRPC_DATA_LOSS = 15
GRPC_UNAUTHENTICATED = 16

_HTTP_TO_GRPC: dict[int, int] = {
    200: GRPC_OK,
    400: GRPC_INVALID_ARGUMENT,
    401: GRPC_UNAUTHENTICATED,
    403: GRPC_PERMISSION_DENIED,
    404: GRPC_NOT_FOUND,
    409: GRPC_ABORTED,
    412: GRPC_FAILED_PRECONDITION,
    429: GRPC_RESOURCE_EXHAUSTED,
    CLIENT_CLOSED: GRPC_CANCELLED,
    500: GRPC_INTERNAL,
    501: GRPC_UNIMPLEMENTED,
    503: GRPC_UNAVAILABLE,
    504: GRPC_DEADLINE_EXCEEDED,
}

_GRPC_TO_HTTP: dict[int, int] = {
    GRPC_OK: 200,
    GRPC_CANCELLED: CLIENT_CLOSED,
    GRPC_UNKNOWN: 500,
    GRPC_INVALID_ARGUMENT: 400,
    GRPC_DEADLINE_EXCEEDED: 504,
    GRPC_NOT_FOUND: 404,
    GRPC_ALREADY_EXISTS: 409,
    GRPC_PERMISSION_DENIED: 403,
    GRPC_UNAUTHENTICATED: 401,
    GRPC_RESOURCE_EXHAUSTED: 429,
    GRPC_ABORTED: 409,
    GRPC_OUT_OF_RANGE: 400,
    GRPC_UNIMPLEMENTED: 501,
    GRPC_INTERNAL: 500,
    GRPC_UNAVAILABLE: 503,
    GRPC_DATA_LOSS: 500,
    GRPC_FAILED_PRECONDITION: 412,
}


def _extract_grpc_int(code: Any) -> int:
    """Extract the integer gRPC code from an int or grpc.StatusCode enum.

    Note: grpc.StatusCode.<NAME>.value is a 2-tuple (int, str), not an int.
    """
    if isinstance(code, int):
        return code
    val = getattr(code, "value", None)
    if isinstance(val, tuple) and len(val) >= 1:
        return int(val[0])
    if isinstance(val, int):
        return val
    return int(code)


def to_grpc_code(http_code: int) -> int:
    """Convert an HTTP status code into the corresponding gRPC integer code."""
    return _HTTP_TO_GRPC.get(http_code, GRPC_UNKNOWN)


def to_grpc_status_code(http_code: int) -> Any:
    """Convert an HTTP status code into a grpc.StatusCode enum value."""
    import grpc

    target = to_grpc_code(http_code)
    for member in grpc.StatusCode:
        if member.value[0] == target:
            return member
    return grpc.StatusCode.UNKNOWN


def from_grpc_code(code: Any) -> int:
    """Convert a gRPC status code (int or grpc.StatusCode) into an HTTP status code."""
    return _GRPC_TO_HTTP.get(_extract_grpc_int(code), 500)


__all__ = [
    "CLIENT_CLOSED",
    "GRPC_OK",
    "GRPC_CANCELLED",
    "GRPC_UNKNOWN",
    "GRPC_INVALID_ARGUMENT",
    "GRPC_DEADLINE_EXCEEDED",
    "GRPC_NOT_FOUND",
    "GRPC_ALREADY_EXISTS",
    "GRPC_PERMISSION_DENIED",
    "GRPC_RESOURCE_EXHAUSTED",
    "GRPC_FAILED_PRECONDITION",
    "GRPC_ABORTED",
    "GRPC_OUT_OF_RANGE",
    "GRPC_UNIMPLEMENTED",
    "GRPC_INTERNAL",
    "GRPC_UNAVAILABLE",
    "GRPC_DATA_LOSS",
    "GRPC_UNAUTHENTICATED",
    "to_grpc_code",
    "to_grpc_status_code",
    "from_grpc_code",
]
