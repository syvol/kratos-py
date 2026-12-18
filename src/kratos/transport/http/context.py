"""HTTP server request Context matching go-kratos/transport/http/context.go."""

from __future__ import annotations

import json as json_lib
import urllib.parse
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from kratos import errors, middleware
from kratos.encoding import form_codec
from kratos.transport.base import Header
from kratos.transport.http.transport import HTTPTransport

if TYPE_CHECKING:
    from kratos.transport.http.server import Server

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]


class Context:
    """Per-request HTTP/WebSocket server context for Kratos HTTP routes."""

    def __init__(
        self,
        *,
        scope: dict[str, Any],
        receive: ASGIReceive,
        send: ASGISend,
        server: Server,
        transport: HTTPTransport,
        vars_dict: dict[str, str],
    ) -> None:
        self.scope = scope
        self.receive = receive
        self.send = send
        self._server = server
        self._transport = transport
        self._vars_raw: dict[str, str] = dict(vars_dict)
        self._body_cache: bytes | None = None
        self._query_cache: dict[str, list[str]] | None = None
        self._response_started = False

    @property
    def method(self) -> str:
        if self.scope.get("type") == "websocket":
            return "GET"
        return str(self.scope.get("method", "GET")).upper()

    @property
    def path(self) -> str:
        return str(self.scope.get("path", "/"))

    @property
    def header(self) -> Header:
        return self._transport.request_header

    @property
    def reply_header(self) -> Header:
        return self._transport.reply_header

    @property
    def vars(self) -> dict[str, list[str]]:
        return {k: [v] for k, v in self._vars_raw.items()}

    def var(self, key: str) -> str:
        return self._vars_raw.get(key, "")

    @property
    def query(self) -> dict[str, list[str]]:
        if self._query_cache is None:
            raw_qs = self.scope.get("query_string", b"")
            qs_str = raw_qs.decode("latin-1") if isinstance(raw_qs, (bytes, bytearray)) else str(raw_qs)
            self._query_cache = urllib.parse.parse_qs(qs_str, keep_blank_values=True) if qs_str else {}
        return self._query_cache

    @property
    def response_started(self) -> bool:
        return self._response_started

    def mark_response_started(self) -> None:
        self._response_started = True

    def set_operation(self, operation: str) -> None:
        """Set the Kratos operation name on the current HTTPTransport."""
        self._transport.operation = operation

    def middleware(self, handler: middleware.Handler) -> middleware.Handler:
        """Wrap handler with all server middlewares matching the current operation."""
        ms = self._server._matcher.match(self._transport.operation)
        if not ms:
            return handler
        return middleware.chain(*ms)(handler)

    async def read_body(self) -> bytes:
        """Read and cache the full HTTP request body from ASGI receive."""
        if self._body_cache is not None:
            return self._body_cache
        chunks: list[bytes] = []
        while True:
            msg = await self.receive()
            msg_type = msg.get("type")
            if msg_type == "http.request":
                body = msg.get("body", b"")
                if body:
                    chunks.append(body)
                if not msg.get("more_body", False):
                    break
            elif msg_type == "http.disconnect":
                break
            else:
                break
        self._body_cache = b"".join(chunks)
        return self._body_cache

    async def bind(self, target: Any) -> Any:
        """Decode the HTTP request body into target."""
        body = await self.read_body()
        return self._server._dec_body(self.header, body, target)

    def bind_vars(self, target: Any) -> Any:
        """Decode URL path variables into target."""
        return self._server._dec_vars(self.vars, target)

    def bind_query(self, target: Any) -> Any:
        """Decode URL query parameters into target."""
        return self._server._dec_query(self.query, target)

    async def bind_form(self, target: Any) -> Any:
        """Decode URL-encoded form body + query parameters into target."""
        body = await self.read_body()
        merged: dict[str, list[str]] = {k: list(v) for k, v in self.query.items()}
        if body:
            parsed = urllib.parse.parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
            for k, vals in parsed.items():
                merged.setdefault(k, []).extend(vals)
        try:
            return form_codec.decode_values(target, merged)
        except Exception as exc:
            raise errors.bad_request("CODEC", str(exc)).with_cause(exc) from exc

    async def send_raw(self, status_code: int, body: bytes) -> None:
        """Send a complete unary HTTP response via ASGI send."""
        self._response_started = True
        raw_headers = [
            (k.lower().encode("latin-1"), v.encode("latin-1"))
            for k, v in self.reply_header.to_httpx_list()
        ]
        await self.send(
            {
                "type": "http.response.start",
                "status": status_code,
                "headers": raw_headers,
            }
        )
        await self.send(
            {
                "type": "http.response.body",
                "body": body,
                "more_body": False,
            }
        )

    async def result(self, status_code: int, v: Any) -> None:
        """Encode v using server response_encoder and send HTTP response."""
        code, data = self._server._enc(self.header, self.reply_header, status_code, v)
        await self.send_raw(code, data)

    async def blob(self, status_code: int, content_type: str, data: bytes) -> None:
        """Send raw binary data with the given Content-Type."""
        self.reply_header.set("Content-Type", content_type)
        await self.send_raw(status_code, data)

    async def json(self, status_code: int, v: Any) -> None:
        """Send JSON-encoded data."""
        self.reply_header.set("Content-Type", "application/json")
        data = json_lib.dumps(v, ensure_ascii=False).encode("utf-8")
        await self.send_raw(status_code, data)

    async def string(self, status_code: int, text: str) -> None:
        """Send plain text response."""
        self.reply_header.set("Content-Type", "text/plain; charset=utf-8")
        await self.send_raw(status_code, text.encode("utf-8"))


__all__ = ["ASGIReceive", "ASGISend", "Context"]
