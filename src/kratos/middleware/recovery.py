"""Recovery middleware converting unexpected exceptions to KratosError."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import Any

from kratos import errors
from kratos.middleware.base import Handler, Middleware

_logger = logging.getLogger("kratos.middleware.recovery")

RecoveryHandler = Callable[[Any, Exception], Exception | Awaitable[Exception]]


def recovery(
    *,
    handler: RecoveryHandler | None = None,
    logger: logging.Logger | None = None,
) -> Middleware:
    """Middleware that converts unexpected non-KratosError exceptions into Error(500).

    - Kratos Error exceptions pass through untouched.
    - asyncio.CancelledError (BaseException) is never swallowed.
    """
    log = logger or _logger

    def _mw(next_handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            try:
                return await next_handler(req)
            except errors.Error:
                raise
            except Exception as exc:
                log.exception("recovered unexpected exception for req=%r", req)
                if handler is not None:
                    res = handler(req, exc)
                    if isinstance(res, Awaitable):
                        res = await res
                    raise res from exc
                raise errors.internal_server("RECOVERY", str(exc)).with_cause(exc) from exc

        return _inner

    return _mw


client = recovery
server = recovery

__all__ = ["RecoveryHandler", "recovery", "client", "server"]
