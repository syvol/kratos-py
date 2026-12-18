"""HTTP router and Google API path template compiler matching go-kratos/transport/http/router.go."""

from __future__ import annotations

import posixpath
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from kratos.transport.http.context import Context
    from kratos.transport.http.server import ASGIApp, FilterFunc, Server

RouteHandler = Callable[["Context"], Awaitable[None]]

_TEMPLATE_TOKEN_RE = re.compile(r"\{([^{}]+)\}")


@dataclass(frozen=True)
class RouteInfo:
    """Registered HTTP route descriptor."""

    method: str
    path: str


def _join_route_path(prefix: str, relative_path: str) -> str:
    p1 = prefix.strip()
    p2 = relative_path.strip()
    if not p1 or p1 == "/":
        joined = p2
    elif not p2 or p2 == "/":
        joined = p1
    else:
        joined = p1.rstrip("/") + "/" + p2.lstrip("/")
    if not joined.startswith("/"):
        joined = "/" + joined
    # Preserve single "/" or clean redundant slashes without touching template braces
    while "//" in joined:
        joined = joined.replace("//", "/")
    return joined


def _pattern_to_regex(pattern: str) -> str:
    segs = pattern.split("/")
    out: list[str] = []
    for seg in segs:
        if seg == "*":
            out.append("[^/]+")
        elif seg == "**":
            out.append(".*")
        else:
            out.append(re.escape(seg))
    return "/".join(out)


def compile_path_template(
    template: str,
    *,
    strict_slash: bool = True,
) -> tuple[re.Pattern[str], list[str], int]:
    """Compile a Kratos / Google HTTP path template into a regex and ordered var names.

    Supports:
      - ``/v1/items/{id}``
      - ``/v1/users/{user.id}`` (dotted proto paths via synthetic regex group names)
      - ``/v1/books/{name=shelves/*/books/*}``
      - ``/v1/files/{filepath=**}``
    """
    norm = template if template.startswith("/") else "/" + template
    if len(norm) > 1 and norm.endswith("/"):
        norm = norm[:-1]

    var_names: list[str] = []
    regex_parts: list[str] = ["^"]
    pos = 0
    literal_chars = 0

    for match in _TEMPLATE_TOKEN_RE.finditer(norm):
        lit = norm[pos : match.start()]
        if lit:
            regex_parts.append(re.escape(lit))
            literal_chars += len(lit)

        expr = match.group(1).strip()
        if "=" in expr:
            var_name, pattern = expr.split("=", 1)
            var_name = var_name.strip()
            seg_re = _pattern_to_regex(pattern.strip())
        elif ":" in expr:
            var_name, seg_re = expr.split(":", 1)
            var_name = var_name.strip()
            seg_re = seg_re.strip()
        else:
            var_name = expr
            seg_re = "[^/]+"

        group_name = f"g{len(var_names)}"
        var_names.append(var_name)
        regex_parts.append(f"(?P<{group_name}>{seg_re})")
        pos = match.end()

    tail = norm[pos:]
    if tail:
        regex_parts.append(re.escape(tail))
        literal_chars += len(tail)

    if strict_slash and norm != "/":
        regex_parts.append("/?$")
    else:
        regex_parts.append("$")

    return re.compile("".join(regex_parts)), var_names, literal_chars


@dataclass
class _RouteEntry:
    method: str
    path_template: str
    regex: re.Pattern[str]
    var_names: list[str]
    literal_score: int
    order: int
    handler: RouteHandler
    filters: tuple[FilterFunc, ...]
    is_streaming: bool


class RouteTable:
    """Internal route table with literal-specificity ordering and 405 detection."""

    def __init__(self, *, strict_slash: bool = True) -> None:
        self._strict_slash = strict_slash
        self._entries: list[_RouteEntry] = []
        self._counter = 0

    def add(
        self,
        method: str,
        path_template: str,
        handler: RouteHandler,
        *,
        filters: Sequence[FilterFunc] = (),
        is_streaming: bool = False,
    ) -> None:
        regex, var_names, literal_score = compile_path_template(
            path_template,
            strict_slash=self._strict_slash,
        )
        entry = _RouteEntry(
            method=method.upper(),
            path_template=path_template,
            regex=regex,
            var_names=var_names,
            literal_score=literal_score,
            order=self._counter,
            handler=handler,
            filters=tuple(filters),
            is_streaming=is_streaming,
        )
        self._counter += 1
        self._entries.append(entry)
        # Prefer routes with fewer variables and longer literal segments, preserving registration order on ties
        self._entries.sort(key=lambda e: (len(e.var_names), -e.literal_score, e.order))

    def match(self, method: str, path: str) -> tuple[_RouteEntry | None, dict[str, str], bool]:
        """Match (method, path). Returns (entry, vars_dict, path_matched_other_method)."""
        want_method = method.upper()
        matched_other_method = False
        for entry in self._entries:
            m = entry.regex.match(path)
            if m is None:
                continue
            if entry.method == "*" or entry.method == want_method:
                vars_dict = {
                    var_name: m.group(f"g{idx}")
                    for idx, var_name in enumerate(entry.var_names)
                }
                return entry, vars_dict, False
            matched_other_method = True
        return None, {}, matched_other_method

    def route_infos(self) -> list[RouteInfo]:
        return [RouteInfo(method=e.method, path=e.path_template) for e in self._entries]


class Router:
    """HTTP route group builder attached to an http.Server."""

    def __init__(
        self,
        prefix: str,
        srv: Server,
        filters: Sequence[FilterFunc] = (),
    ) -> None:
        self._prefix = prefix
        self._srv = srv
        self._filters: tuple[FilterFunc, ...] = tuple(filters)

    def group(self, prefix: str, *filters: FilterFunc) -> Router:
        new_prefix = _join_route_path(self._prefix, prefix)
        return Router(new_prefix, self._srv, (*self._filters, *filters))

    def handle(
        self,
        method: str,
        relative_path: str,
        handler: RouteHandler,
        *filters: FilterFunc,
        is_streaming: bool = False,
    ) -> None:
        full_path = _join_route_path(self._prefix, relative_path)
        self._srv._add_route(
            method,
            full_path,
            handler,
            filters=(*self._filters, *filters),
            is_streaming=is_streaming,
        )

    def get(self, path: str, handler: RouteHandler, *filters: FilterFunc, is_streaming: bool = False) -> None:
        self.handle("GET", path, handler, *filters, is_streaming=is_streaming)

    def head(self, path: str, handler: RouteHandler, *filters: FilterFunc) -> None:
        self.handle("HEAD", path, handler, *filters)

    def post(self, path: str, handler: RouteHandler, *filters: FilterFunc, is_streaming: bool = False) -> None:
        self.handle("POST", path, handler, *filters, is_streaming=is_streaming)

    def put(self, path: str, handler: RouteHandler, *filters: FilterFunc, is_streaming: bool = False) -> None:
        self.handle("PUT", path, handler, *filters, is_streaming=is_streaming)

    def patch(self, path: str, handler: RouteHandler, *filters: FilterFunc, is_streaming: bool = False) -> None:
        self.handle("PATCH", path, handler, *filters, is_streaming=is_streaming)

    def delete(self, path: str, handler: RouteHandler, *filters: FilterFunc, is_streaming: bool = False) -> None:
        self.handle("DELETE", path, handler, *filters, is_streaming=is_streaming)

    def options(self, path: str, handler: RouteHandler, *filters: FilterFunc) -> None:
        self.handle("OPTIONS", path, handler, *filters)


__all__ = [
    "RouteHandler",
    "RouteInfo",
    "compile_path_template",
    "RouteTable",
    "Router",
]
