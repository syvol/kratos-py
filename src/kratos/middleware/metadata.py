"""Metadata propagation middleware matching go-kratos/middleware/metadata (including PathEscape)."""

from __future__ import annotations

import urllib.parse
from collections.abc import Mapping, Sequence
from typing import Any

from kratos import metadata as md_pkg
from kratos import transport
from kratos.middleware.base import Handler, Middleware

# Matches Go net/url.PathEscape safe characters: unreserved + sub-delims allowed in path segments
_GO_PATH_ESCAPE_SAFE = "-_.~$&+,:;=@"


def needs_escape(value: str) -> bool:
    """Return True if value contains '%', control chars (< 0x20), or non-ASCII bytes (> 0x7e)."""
    for b in value.encode("utf-8"):
        if b == 0x25 or b < 0x20 or b > 0x7E:
            return True
    return False


def encode_value(value: str) -> str:
    """Percent-encode non-header-safe metadata values matching go-kratos url.PathEscape."""
    if not needs_escape(value):
        return value
    return urllib.parse.quote(value, safe=_GO_PATH_ESCAPE_SAFE)


def decode_value(value: str) -> str:
    """Reverse encode_value; values without '%' are returned untouched."""
    if "%" not in value:
        return value
    return urllib.parse.unquote(value)


def _has_prefix(key: str, prefixes: tuple[str, ...]) -> bool:
    lk = key.lower()
    return any(lk.startswith(p) for p in prefixes)


def client(
    *,
    constants: md_pkg.Metadata | Mapping[str, str | Sequence[str]] | None = None,
    prefixes: Sequence[str] = ("x-md-global-",),
) -> Middleware:
    """Client-side metadata propagation middleware."""
    const_md = md_pkg.Metadata(constants) if constants is not None else md_pkg.Metadata()
    norm_prefixes = tuple(p.lower() for p in prefixes)

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_client_context()
            if tr is None:
                return await handler(req)

            header = tr.request_header
            # 1. Constant metadata (e.g. x-md-local-*)
            for k, vals in const_md.items():
                for v in vals:
                    header.add(k, encode_value(v))

            # 2. Explicit client context metadata
            client_md = md_pkg.from_client_context()
            if client_md is not None:
                for k, vals in client_md.items():
                    for v in vals:
                        header.add(k, encode_value(v))

            # 3. Propagated server context metadata (x-md-global-*)
            server_md = md_pkg.from_server_context()
            if server_md is not None:
                for k, vals in server_md.items():
                    if _has_prefix(k, norm_prefixes):
                        for v in vals:
                            header.add(k, encode_value(v))

            return await handler(req)

        return _inner

    return _mw


def server(
    *,
    constants: md_pkg.Metadata | Mapping[str, str | Sequence[str]] | None = None,
    prefixes: Sequence[str] = ("x-md-",),
) -> Middleware:
    """Server-side metadata extraction middleware."""
    const_md = md_pkg.Metadata(constants) if constants is not None else md_pkg.Metadata()
    norm_prefixes = tuple(p.lower() for p in prefixes)

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_server_context()
            if tr is None:
                return await handler(req)

            md = const_md.clone()
            header = tr.request_header
            for k in header.keys():
                if _has_prefix(k, norm_prefixes):
                    for v in header.values(k):
                        md.add(k, decode_value(v))

            with md_pkg.server_context(md):
                return await handler(req)

        return _inner

    return _mw


__all__ = [
    "needs_escape",
    "encode_value",
    "decode_value",
    "client",
    "server",
]
