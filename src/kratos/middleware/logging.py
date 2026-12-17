"""Structured logging middleware matching go-kratos/middleware/logging."""

from __future__ import annotations

import logging
import time
from typing import Any, Protocol, runtime_checkable

from kratos import errors, transport
from kratos.middleware.base import Handler, Middleware

_default_logger = logging.getLogger("kratos.middleware.logging")


@runtime_checkable
class Redacter(Protocol):
    """Objects implementing redact() control how their args are logged."""

    def redact(self) -> str: ...


def _extract_args(req: Any) -> str:
    if isinstance(req, Redacter):
        return req.redact()
    return str(req)


def _make_logging_middleware(
    *,
    is_client: bool,
    logger: logging.Logger | None = None,
) -> Middleware:
    log = logger or _default_logger
    role = "client" if is_client else "server"

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            start = time.monotonic()
            tr = transport.from_client_context() if is_client else transport.from_server_context()
            component = str(tr.kind) if tr is not None else ""
            operation = tr.operation if tr is not None else ""

            err: BaseException | None = None
            try:
                return await handler(req)
            except BaseException as exc:
                err = exc
                raise
            finally:
                latency = time.monotonic() - start
                se = errors.from_error(err)
                status_code = se.code if se is not None else 200
                err_reason = se.reason if se is not None else ""
                args_str = _extract_args(req)
                extra = {
                    "kind": role,
                    "component": component,
                    "operation": operation,
                    "req_args": args_str,
                    "code": status_code,
                    "reason": err_reason,
                    "latency": latency,
                }
                if err is not None:
                    log.error(
                        "%s request component=%s operation=%s args=%s code=%d reason=%s latency=%.6fs error=%s",
                        role,
                        component,
                        operation,
                        args_str,
                        status_code,
                        err_reason,
                        latency,
                        err,
                        extra=extra,
                    )
                else:
                    log.info(
                        "%s request component=%s operation=%s args=%s code=%d reason=%s latency=%.6fs",
                        role,
                        component,
                        operation,
                        args_str,
                        status_code,
                        err_reason,
                        latency,
                        extra=extra,
                    )

        return _inner

    return _mw


def client(logger: logging.Logger | None = None) -> Middleware:
    """Client structured logging middleware."""
    return _make_logging_middleware(is_client=True, logger=logger)


def server(logger: logging.Logger | None = None) -> Middleware:
    """Server structured logging middleware."""
    return _make_logging_middleware(is_client=False, logger=logger)


__all__ = ["Redacter", "client", "server"]
