"""Operation-selective middleware routing matching go-kratos/middleware/selector."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from kratos import transport
from kratos.middleware.base import Handler, Middleware, chain

MatchFunc = Callable[[str], bool]


class SelectorBuilder:
    """Builder that conditionally applies middlewares based on transport operation."""

    def __init__(self, *middlewares: Middleware, is_client: bool = False) -> None:
        self._is_client = is_client
        self._middlewares: tuple[Middleware, ...] = middlewares
        self._prefixes: list[str] = []
        self._regexes: list[str] = []
        self._paths: list[str] = []
        self._match_fn: MatchFunc | None = None
        self._compiled: list[re.Pattern[str]] = []

    def prefix(self, *prefixes: str) -> SelectorBuilder:
        self._prefixes = list(prefixes)
        return self

    def regex(self, *patterns: str) -> SelectorBuilder:
        self._regexes = list(patterns)
        return self

    def path(self, *paths: str) -> SelectorBuilder:
        self._paths = list(paths)
        return self

    def match(self, fn: MatchFunc) -> SelectorBuilder:
        self._match_fn = fn
        return self

    def _matches(self) -> bool:
        tr = transport.from_client_context() if self._is_client else transport.from_server_context()
        if tr is None:
            return False
        op = tr.operation
        for p in self._prefixes:
            if op.startswith(p):
                return True
        for r in self._compiled:
            if r.fullmatch(op) is not None:
                return True
        for p in self._paths:
            if op == p:
                return True
        if self._match_fn is not None and self._match_fn(op):
            return True
        return False

    def build(self) -> Middleware:
        self._compiled = [re.compile(pat) for pat in self._regexes]
        ms = self._middlewares

        def _mw(handler: Handler) -> Handler:
            wrapped = chain(*ms)(handler)

            async def _inner(req: Any) -> Any:
                if not self._matches():
                    return await handler(req)
                return await wrapped(req)

            return _inner

        return _mw


def client(*middlewares: Middleware) -> SelectorBuilder:
    """Create a client-side operation selector middleware builder."""
    return SelectorBuilder(*middlewares, is_client=True)


def server(*middlewares: Middleware) -> SelectorBuilder:
    """Create a server-side operation selector middleware builder."""
    return SelectorBuilder(*middlewares, is_client=False)


# PascalCase aliases matching go-kratos
Client = client
Server = server

__all__ = ["MatchFunc", "SelectorBuilder", "client", "server", "Client", "Server"]
