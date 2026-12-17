"""Convenience HTTP error constructors and predicates matching go-kratos/errors/types.go."""

from __future__ import annotations

from kratos.errors.errors import Error, code, new
from kratos.errors.status import CLIENT_CLOSED


def bad_request(reason: str, message: str) -> Error:
    return new(400, reason, message)


def is_bad_request(err: BaseException | None) -> bool:
    return code(err) == 400


def unauthorized(reason: str, message: str) -> Error:
    return new(401, reason, message)


def is_unauthorized(err: BaseException | None) -> bool:
    return code(err) == 401


def forbidden(reason: str, message: str) -> Error:
    return new(403, reason, message)


def is_forbidden(err: BaseException | None) -> bool:
    return code(err) == 403


def not_found(reason: str, message: str) -> Error:
    return new(404, reason, message)


def is_not_found(err: BaseException | None) -> bool:
    return code(err) == 404


def conflict(reason: str, message: str) -> Error:
    return new(409, reason, message)


def is_conflict(err: BaseException | None) -> bool:
    return code(err) == 409


def too_many_requests(reason: str, message: str) -> Error:
    return new(429, reason, message)


def is_too_many_requests(err: BaseException | None) -> bool:
    return code(err) == 429


def client_closed(reason: str, message: str) -> Error:
    return new(CLIENT_CLOSED, reason, message)


def is_client_closed(err: BaseException | None) -> bool:
    return code(err) == CLIENT_CLOSED


def internal_server(reason: str, message: str) -> Error:
    return new(500, reason, message)


def is_internal_server(err: BaseException | None) -> bool:
    return code(err) == 500


def service_unavailable(reason: str, message: str) -> Error:
    return new(503, reason, message)


def is_service_unavailable(err: BaseException | None) -> bool:
    return code(err) == 503


def gateway_timeout(reason: str, message: str) -> Error:
    return new(504, reason, message)


def is_gateway_timeout(err: BaseException | None) -> bool:
    return code(err) == 504


__all__ = [
    "bad_request",
    "is_bad_request",
    "unauthorized",
    "is_unauthorized",
    "forbidden",
    "is_forbidden",
    "not_found",
    "is_not_found",
    "conflict",
    "is_conflict",
    "too_many_requests",
    "is_too_many_requests",
    "client_closed",
    "is_client_closed",
    "internal_server",
    "is_internal_server",
    "service_unavailable",
    "is_service_unavailable",
    "gateway_timeout",
    "is_gateway_timeout",
]
