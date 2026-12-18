"""ASGI 3.0 HTTP/SSE/WebSocket Server matching go-kratos/transport/http/server.go."""

from __future__ import annotations

import asyncio
import logging
import socket
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from kratos import errors, middleware
from kratos.middleware.matcher import Matcher
from kratos.transport.base import (
    Header,
    extract_host_port,
    parse_host_port,
    server_transport_context,
)
from kratos.transport.http.codec import (
    DecodeQueryFunc,
    DecodeServerRequestFunc,
    DecodeVarsFunc,
    EncodeServerErrorFunc,
    EncodeServerResponseFunc,
    default_error_encoder,
    default_request_decoder,
    default_request_query,
    default_request_vars,
    default_response_encoder,
)
from kratos.transport.http.context import ASGIReceive, ASGISend, Context
from kratos.transport.http.router import RouteHandler, RouteInfo, Router, RouteTable
from kratos.transport.http.transport import HTTPTransport

_logger = logging.getLogger("kratos.transport.http.server")

ASGIApp = Callable[[dict[str, Any], ASGIReceive, ASGISend], Awaitable[None]]
FilterFunc = Callable[[ASGIApp], ASGIApp]


def filter_chain(*filters: FilterFunc) -> FilterFunc:
    """Compose ASGI filters from outermost to innermost."""

    def _chained(app: ASGIApp) -> ASGIApp:
        cur = app
        for f in reversed(filters):
            cur = f(cur)
        return cur

    return _chained


class Server:
    """ASGI 3.0 HTTP server supporting Unary, SSE, WebSocket, Kratos Middleware, and uvicorn serving."""

    def __init__(
        self,
        *,
        address: str = "0.0.0.0:0",
        timeout: float = 1.0,
        middlewares: Sequence[middleware.Middleware] = (),
        filters: Sequence[FilterFunc] = (),
        endpoint: str | None = None,
        strict_slash: bool = True,
        path_prefix: str = "",
        ssl_certfile: str | None = None,
        ssl_keyfile: str | None = None,
        vars_decoder: DecodeVarsFunc = default_request_vars,
        query_decoder: DecodeQueryFunc = default_request_query,
        request_decoder: DecodeServerRequestFunc = default_request_decoder,
        response_encoder: EncodeServerResponseFunc = default_response_encoder,
        error_encoder: EncodeServerErrorFunc = default_error_encoder,
    ) -> None:
        self._address = address
        self._timeout = timeout
        self._matcher = Matcher()
        if middlewares:
            self._matcher.use(*middlewares)
        self._filters: list[FilterFunc] = list(filters)
        self._explicit_endpoint = endpoint
        self._endpoint_url: str | None = endpoint
        self._strict_slash = strict_slash
        self._path_prefix = path_prefix
        self._ssl_certfile = ssl_certfile
        self._ssl_keyfile = ssl_keyfile

        self._dec_vars = vars_decoder
        self._dec_query = query_decoder
        self._dec_body = request_decoder
        self._enc = response_encoder
        self._ene = error_encoder

        self._routes = RouteTable(strict_slash=strict_slash)
        self._sock: socket.socket | None = None
        self._uvicorn: Any = None
        self._started_event = asyncio.Event()
        self._stopped_event = asyncio.Event()
        self._stopped_event.set()
        self._running = False

    def use(self, selector: str, *ms: middleware.Middleware) -> None:
        """Attach middlewares to operations matching selector ('/*', '/pkg.Svc/*', '/pkg.Svc/Method')."""
        self._matcher.add(selector, *ms)

    def route(self, prefix: str = "/", *filters: FilterFunc) -> Router:
        """Create a Router prefixed with path_prefix + prefix."""
        base = self._path_prefix or "/"
        r = Router(base, self)
        if prefix and prefix != "/":
            return r.group(prefix, *filters)
        if filters:
            return Router(base, self, filters)
        return r

    def _add_route(
        self,
        method: str,
        full_path: str,
        handler: RouteHandler,
        *,
        filters: Sequence[FilterFunc] = (),
        is_streaming: bool = False,
    ) -> None:
        self._routes.add(
            method,
            full_path,
            handler,
            filters=filters,
            is_streaming=is_streaming,
        )

    def walk_route(self, fn: Callable[[RouteInfo], None] | None = None) -> list[RouteInfo]:
        infos = self._routes.route_infos()
        if fn is not None:
            for info in infos:
                fn(info)
        return infos

    def _listen_and_endpoint(self) -> str:
        if self._sock is None:
            bind_host, bind_port = parse_host_port(self._address)
            family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
            sock = socket.socket(family, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.setblocking(False)
            sock.bind((bind_host, bind_port))
            sock.listen(2048)
            self._sock = sock

        if self._endpoint_url is None:
            actual_port = int(self._sock.getsockname()[1])
            host_port = extract_host_port(self._address, actual_port)
            scheme = "https" if self._ssl_certfile else "http"
            self._endpoint_url = f"{scheme}://{host_port}"
        return self._endpoint_url

    def endpoint(self) -> str:
        """Return the advertizable server endpoint URL, binding socket lazily if needed."""
        return self._listen_and_endpoint()

    async def start(self) -> None:
        """Start serving HTTP/SSE/WebSocket traffic via uvicorn until stop() is called."""
        import uvicorn

        ep = self._listen_and_endpoint()
        assert self._sock is not None

        self._started_event.clear()
        self._stopped_event.clear()
        self._running = True

        config_kwargs: dict[str, Any] = {
            "app": self,
            "log_level": "warning",
            "ws": "auto",
            "lifespan": "off",
            "access_log": False,
        }
        if self._ssl_certfile:
            config_kwargs["ssl_certfile"] = self._ssl_certfile
        if self._ssl_keyfile:
            config_kwargs["ssl_keyfile"] = self._ssl_keyfile

        config = uvicorn.Config(**config_kwargs)
        uv_srv = uvicorn.Server(config)
        # Prevent uvicorn from hijacking process-wide SIGINT/SIGTERM away from kratos.App
        uv_srv.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        self._uvicorn = uv_srv

        async def _watch_started() -> None:
            while self._running and not uv_srv.started and not uv_srv.should_exit:
                await asyncio.sleep(0.01)
            self._started_event.set()

        watch_task = asyncio.create_task(_watch_started())
        _logger.info("[HTTP] server listening on %s", ep)
        try:
            await uv_srv.serve(sockets=[self._sock])
        finally:
            self._running = False
            self._started_event.set()
            if not watch_task.done():
                watch_task.cancel()
                try:
                    await watch_task
                except asyncio.CancelledError:
                    pass
            if self._sock is not None:
                try:
                    self._sock.close()
                except OSError:
                    pass
                self._sock = None
            self._uvicorn = None
            self._stopped_event.set()

    async def wait_started(self) -> None:
        """Await until the HTTP server has started accepting connections."""
        await self._started_event.wait()

    async def stop(self, timeout: float | None = 5.0) -> None:
        """Gracefully stop the HTTP server."""
        _logger.info("[HTTP] server stopping")
        if self._uvicorn is not None:
            self._uvicorn.should_exit = True
            try:
                if timeout is not None and timeout > 0:
                    await asyncio.wait_for(self._stopped_event.wait(), timeout=timeout)
                else:
                    await self._stopped_event.wait()
            except asyncio.TimeoutError:
                _logger.warning("[HTTP] server graceful stop timed out, forcing exit")
                if self._uvicorn is not None:
                    self._uvicorn.force_exit = True
                await self._stopped_event.wait()
        elif self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    async def __call__(self, scope: dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
        """ASGI 3.0 application entrypoint supporting http, websocket, and lifespan."""
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            await self._handle_lifespan(receive, send)
            return

        app: ASGIApp = self._dispatch
        if self._filters:
            app = filter_chain(*self._filters)(app)
        await app(scope, receive, send)

    async def _handle_lifespan(self, receive: ASGIReceive, send: ASGISend) -> None:
        while True:
            msg = await receive()
            msg_type = msg.get("type")
            if msg_type == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif msg_type == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _dispatch(self, scope: dict[str, Any], receive: ASGIReceive, send: ASGISend) -> None:
        scope_type = scope.get("type")
        if scope_type not in ("http", "websocket"):
            return

        method = "GET" if scope_type == "websocket" else str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        req_header = Header(
            (k.decode("latin-1"), v.decode("latin-1"))
            for k, v in scope.get("headers", ())
        )
        reply_header = Header()

        entry, vars_dict, matched_other_method = self._routes.match(method, path)
        if entry is None:
            if scope_type == "websocket":
                await receive()
                await send({"type": "websocket.close", "code": 1008})
                return
            err = (
                errors.new(405, "METHOD_NOT_ALLOWED", f"method {method} not allowed for {path}")
                if matched_other_method
                else errors.not_found("NOT_FOUND", f"path {path} not found")
            )
            code, data = self._ene(req_header, reply_header, err)
            raw_headers = [
                (k.lower().encode("latin-1"), v.encode("latin-1"))
                for k, v in reply_header.to_httpx_list()
            ]
            await send({"type": "http.response.start", "status": code, "headers": raw_headers})
            await send({"type": "http.response.body", "body": data, "more_body": False})
            return

        tr = HTTPTransport(
            endpoint=self._endpoint_url or "",
            operation=entry.path_template,
            request_header=req_header,
            reply_header=reply_header,
            path_template=entry.path_template,
            method=method,
        )

        async def _run_route(
            inner_scope: dict[str, Any],
            inner_receive: ASGIReceive,
            inner_send: ASGISend,
        ) -> None:
            ctx = Context(
                scope=inner_scope,
                receive=inner_receive,
                send=inner_send,
                server=self,
                transport=tr,
                vars_dict=vars_dict,
            )
            with server_transport_context(tr):
                try:
                    if not entry.is_streaming and self._timeout > 0:
                        async with asyncio.timeout(self._timeout):
                            await entry.handler(ctx)
                    else:
                        await entry.handler(ctx)
                except asyncio.TimeoutError as te:
                    if scope_type == "http" and not ctx.response_started:
                        kerr = errors.gateway_timeout("DEADLINE_EXCEEDED", "request timeout").with_cause(te)
                        code, data = self._ene(ctx.header, ctx.reply_header, kerr)
                        await ctx.send_raw(code, data)
                except BaseException as exc:
                    if isinstance(exc, asyncio.CancelledError):
                        raise
                    if scope_type == "http" and not ctx.response_started:
                        code, data = self._ene(ctx.header, ctx.reply_header, exc)
                        await ctx.send_raw(code, data)
                    elif scope_type == "websocket" and not ctx.response_started:
                        await inner_send({"type": "websocket.close", "code": 1011})

        route_app: ASGIApp = _run_route
        if entry.filters:
            route_app = filter_chain(*entry.filters)(route_app)
        await route_app(scope, receive, send)


__all__ = [
    "ASGIApp",
    "FilterFunc",
    "filter_chain",
    "Server",
]
