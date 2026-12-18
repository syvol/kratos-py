"""Middleware operation matcher matching go-kratos/internal/matcher/middleware.go."""

from __future__ import annotations

from kratos.middleware.base import Middleware


class Matcher:
    """Matches default, exact-operation, and longest-prefix middlewares."""

    def __init__(self) -> None:
        self._defaults: list[Middleware] = []
        self._prefixes: list[str] = []
        self._matches: dict[str, list[Middleware]] = {}

    def use(self, *ms: Middleware) -> None:
        """Append default middlewares applied to all operations."""
        self._defaults.extend(ms)

    def add(self, selector: str, *ms: Middleware) -> None:
        """Register middlewares for an exact operation or trailing '*' prefix."""
        if selector.endswith("*"):
            prefix = selector[:-1]
            if prefix not in self._prefixes:
                self._prefixes.append(prefix)
                # Sort longest prefix first
                self._prefixes.sort(key=len, reverse=True)
            self._matches.setdefault(prefix, []).extend(ms)
        else:
            self._matches.setdefault(selector, []).extend(ms)

    def match(self, operation: str) -> list[Middleware]:
        """Return the ordered list of middlewares applicable to operation."""
        ms: list[Middleware] = list(self._defaults)
        exact = self._matches.get(operation)
        if exact is not None:
            ms.extend(exact)
            return ms
        for prefix in self._prefixes:
            if operation.startswith(prefix):
                ms.extend(self._matches[prefix])
                return ms
        return ms


__all__ = ["Matcher"]
