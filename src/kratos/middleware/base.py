"""Core middleware types and chaining matching go-kratos/middleware."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

Handler = Callable[[Any], Awaitable[Any]]
Middleware = Callable[[Handler], Handler]


def chain(*middlewares: Middleware) -> Middleware:
    """Compose middlewares from outermost (first) to innermost (last)."""

    def _chained(next_handler: Handler) -> Handler:
        handler = next_handler
        for mw in reversed(middlewares):
            handler = mw(handler)
        return handler

    return _chained


__all__ = ["Handler", "Middleware", "chain"]
