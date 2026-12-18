"""Async gRPC Server matching go-kratos/transport/grpc/server.go + interceptor.go."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Sequence
from typing import Any

import grpc
import grpc.aio
from grpc_status import rpc_status

from kratos import errors, middleware
from kratos.middleware.matcher import Matcher
from kratos.transport.base import (
    Header,
    extract_host_port,
    parse_host_port,
    server_transport_context,
)
from kratos.transport.grpc.transport import GRPCTransport

_logger = logging.getLogger("kratos.transport.grpc.server")


def _header_from_grpc_md(md: Any) -> Header:
    hdr = Header()
    if md:
        for k, v in md:
            if isinstance(v, str):
                hdr.add(str(k), v)
    return hdr


async def _abort_with_kratos_error(context: grpc.aio.ServicerContext, err: errors.Error) -> None:
    st = rpc_status.to_status(err.to_grpc_status())
    await context.abort_with_status(st)


async def _flush_reply_headers(context: grpc.aio.ServicerContext, reply_header: Header) -> None:
    md = reply_header.to_grpc_metadata()
    if md:
        try:
            await context.send_initial_metadata(md)
        except Exception:
            try:
                context.set_trailing_metadata(md)
            except Exception:
                pass


class _KratosServerInterceptor(grpc.aio.ServerInterceptor):
    """Bridges grpc.aio RPC handlers to Kratos ServerTransport, Middlewares, and Error decoding."""

    def __init__(self, server: Server) -> None:
        self._server = server

    async def intercept_service(
        self,
        continuation: Any,
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler | None:
        handler = await continuation(handler_call_details)
        if handler is None:
            return None

        method = handler_call_details.method
        # Skip internal health/reflection services from user middleware unless explicitly matched
        if method.startswith("/grpc.health.v1.") or method.startswith("/grpc.reflection."):
            return handler

        if not handler.request_streaming and not handler.response_streaming and handler.unary_unary:
            orig_uu = handler.unary_unary

            async def _unary_unary(request: Any, context: grpc.aio.ServicerContext) -> Any:
                tr = GRPCTransport(
                    endpoint=self._server._endpoint_url or "",
                    operation=method,
                    request_header=_header_from_grpc_md(context.invocation_metadata()),
                    reply_header=Header(),
                )
                ms = self._server._matcher.match(method)

                async def _call_orig(req: Any) -> Any:
                    return await orig_uu(req, context)

                wrapped = middleware.chain(*ms)(_call_orig) if ms else _call_orig

                with server_transport_context(tr):
                    try:
                        if self._server._timeout > 0:
                            async with asyncio.timeout(self._server._timeout):
                                reply = await wrapped(request)
                        else:
                            reply = await wrapped(request)
                        await _flush_reply_headers(context, tr.reply_header)
                        return reply
                    except errors.Error as kerr:
                        await _abort_with_kratos_error(context, kerr)
                    except asyncio.TimeoutError as te:
                        await _abort_with_kratos_error(
                            context,
                            errors.gateway_timeout("DEADLINE_EXCEEDED", "request timeout").with_cause(te),
                        )

            return grpc.unary_unary_rpc_method_handler(
                _unary_unary,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )

        if not handler.request_streaming and handler.response_streaming and handler.unary_stream:
            orig_us = handler.unary_stream

            async def _unary_stream(request: Any, context: grpc.aio.ServicerContext) -> None:
                tr = GRPCTransport(
                    endpoint=self._server._endpoint_url or "",
                    operation=method,
                    request_header=_header_from_grpc_md(context.invocation_metadata()),
                    reply_header=Header(),
                )
                ms = self._server._stream_matcher.match(method)

                async def _run_stream(req: Any) -> Any:
                    res = orig_us(req, context)
                    if hasattr(res, "__aiter__"):
                        sent_headers = False
                        async for item in res:
                            if not sent_headers:
                                sent_headers = True
                                await _flush_reply_headers(context, tr.reply_header)
                            await context.write(item)
                        if not sent_headers:
                            await _flush_reply_headers(context, tr.reply_header)
                        return None
                    if inspect.isawaitable(res):
                        await _flush_reply_headers(context, tr.reply_header)
                        return await res
                    return None

                wrapped = middleware.chain(*ms)(_run_stream) if ms else _run_stream

                with server_transport_context(tr):
                    try:
                        await wrapped(request)
                    except errors.Error as kerr:
                        await _abort_with_kratos_error(context, kerr)

            return grpc.unary_stream_rpc_method_handler(
                _unary_stream,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )

        if handler.request_streaming and not handler.response_streaming and handler.stream_unary:
            orig_su = handler.stream_unary

            async def _stream_unary(request_iterator: Any, context: grpc.aio.ServicerContext) -> Any:
                tr = GRPCTransport(
                    endpoint=self._server._endpoint_url or "",
                    operation=method,
                    request_header=_header_from_grpc_md(context.invocation_metadata()),
                    reply_header=Header(),
                )
                ms = self._server._stream_matcher.match(method)

                async def _run_stream(req_iter: Any) -> Any:
                    return await orig_su(req_iter, context)

                wrapped = middleware.chain(*ms)(_run_stream) if ms else _run_stream

                with server_transport_context(tr):
                    try:
                        reply = await wrapped(request_iterator)
                        await _flush_reply_headers(context, tr.reply_header)
                        return reply
                    except errors.Error as kerr:
                        await _abort_with_kratos_error(context, kerr)

            return grpc.stream_unary_rpc_method_handler(
                _stream_unary,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )

        if handler.request_streaming and handler.response_streaming and handler.stream_stream:
            orig_ss = handler.stream_stream

            async def _stream_stream(request_iterator: Any, context: grpc.aio.ServicerContext) -> None:
                tr = GRPCTransport(
                    endpoint=self._server._endpoint_url or "",
                    operation=method,
                    request_header=_header_from_grpc_md(context.invocation_metadata()),
                    reply_header=Header(),
                )
                ms = self._server._stream_matcher.match(method)

                async def _run_stream(req_iter: Any) -> Any:
                    res = orig_ss(req_iter, context)
                    if hasattr(res, "__aiter__"):
                        sent_headers = False
                        async for item in res:
                            if not sent_headers:
                                sent_headers = True
                                await _flush_reply_headers(context, tr.reply_header)
                            await context.write(item)
                        if not sent_headers:
                            await _flush_reply_headers(context, tr.reply_header)
                        return None
                    if inspect.isawaitable(res):
                        await _flush_reply_headers(context, tr.reply_header)
                        return await res
                    return None

                wrapped = middleware.chain(*ms)(_run_stream) if ms else _run_stream

                with server_transport_context(tr):
                    try:
                        await wrapped(request_iterator)
                    except errors.Error as kerr:
                        await _abort_with_kratos_error(context, kerr)

            return grpc.stream_stream_rpc_method_handler(
                _stream_stream,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )

        return handler


class Server:
    """Async Kratos gRPC Server wrapping grpc.aio.Server with Kratos Middlewares, Health, and Reflection."""

    def __init__(
        self,
        *,
        address: str = "0.0.0.0:0",
        timeout: float = 1.0,
        middlewares: Sequence[middleware.Middleware] = (),
        stream_middlewares: Sequence[middleware.Middleware] = (),
        interceptors: Sequence[grpc.aio.ServerInterceptor] = (),
        grpc_options: Sequence[tuple[str, Any]] = (),
        server_credentials: grpc.ServerCredentials | None = None,
        endpoint: str | None = None,
        custom_health: bool = False,
        disable_reflection: bool = False,
    ) -> None:
        self._address = address
        self._timeout = timeout
        self._matcher = Matcher()
        if middlewares:
            self._matcher.use(*middlewares)
        self._stream_matcher = Matcher()
        if stream_middlewares:
            self._stream_matcher.use(*stream_middlewares)

        self._server_credentials = server_credentials
        self._endpoint_url: str | None = endpoint
        self._bound_port: int | None = None
        self._custom_health = custom_health
        self._disable_reflection = disable_reflection
        self._service_names: list[str] = []
        self._reflection_enabled = False
        self._started_event = asyncio.Event()

        all_interceptors: list[grpc.aio.ServerInterceptor] = [
            _KratosServerInterceptor(self),
            *interceptors,
        ]
        self.grpc_server: grpc.aio.Server = grpc.aio.server(
            interceptors=all_interceptors,
            options=grpc_options or None,
        )

        self._health_servicer: Any = None
        if not self._custom_health:
            try:
                from grpc_health.v1 import health, health_pb2, health_pb2_grpc

                self._health_servicer = health.aio.HealthServicer()
                health_pb2_grpc.add_HealthServicer_to_server(self._health_servicer, self.grpc_server)
                self._service_names.append(health_pb2.DESCRIPTOR.services_by_name["Health"].full_name)
            except ImportError:
                self._health_servicer = None

    def use(self, selector: str, *ms: middleware.Middleware) -> None:
        """Attach unary middlewares to operations matching selector."""
        self._matcher.add(selector, *ms)

    def use_stream(self, selector: str, *ms: middleware.Middleware) -> None:
        """Attach stream middlewares to operations matching selector."""
        self._stream_matcher.add(selector, *ms)

    def add_generic_rpc_handlers(self, generic_rpc_handlers: Sequence[Any]) -> None:
        """Delegate to underlying grpc.aio.Server and record service names for reflection."""
        for h in generic_rpc_handlers:
            svc_name_fn = getattr(h, "service_name", None)
            if callable(svc_name_fn):
                name = str(svc_name_fn())
                if name and name not in self._service_names:
                    self._service_names.append(name)
        self.grpc_server.add_generic_rpc_handlers(generic_rpc_handlers)

    def add_registered_method_handlers(self, service_name: str, method_handlers: Any) -> None:
        """Delegate to underlying grpc.aio.Server and record service_name for reflection."""
        if service_name and service_name not in self._service_names:
            self._service_names.append(service_name)
        if hasattr(self.grpc_server, "add_registered_method_handlers"):
            self.grpc_server.add_registered_method_handlers(service_name, method_handlers)

    def _listen_and_endpoint(self) -> str:
        if self._bound_port is None:
            bind_host, bind_port = parse_host_port(self._address)
            bind_addr = f"[{bind_host}]:{bind_port}" if ":" in bind_host else f"{bind_host}:{bind_port}"
            if self._server_credentials is not None:
                self._bound_port = self.grpc_server.add_secure_port(bind_addr, self._server_credentials)
            else:
                self._bound_port = self.grpc_server.add_insecure_port(bind_addr)
            if self._bound_port == 0:
                raise OSError(f"gRPC server failed to bind address {bind_addr!r}")

        if self._endpoint_url is None:
            host_port = extract_host_port(self._address, self._bound_port)
            scheme = "grpcs" if self._server_credentials is not None else "grpc"
            self._endpoint_url = f"{scheme}://{host_port}"
        return self._endpoint_url

    def endpoint(self) -> str:
        """Return the advertizable server endpoint URL, binding port lazily if needed."""
        return self._listen_and_endpoint()

    async def start(self) -> None:
        """Start the gRPC server and block until stop() is called."""
        ep = self._listen_and_endpoint()
        self._started_event.clear()

        if not self._disable_reflection and not self._reflection_enabled:
            try:
                from grpc_reflection.v1alpha import reflection

                names = list(self._service_names)
                if reflection.SERVICE_NAME not in names:
                    names.append(reflection.SERVICE_NAME)
                reflection.enable_server_reflection(tuple(names), self.grpc_server)
                self._reflection_enabled = True
            except ImportError:
                pass

        if self._health_servicer is not None:
            from grpc_health.v1 import health_pb2

            await self._health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
            for svc_name in self._service_names:
                await self._health_servicer.set(svc_name, health_pb2.HealthCheckResponse.SERVING)

        _logger.info("[gRPC] server listening on %s", ep)
        await self.grpc_server.start()
        self._started_event.set()
        await self.grpc_server.wait_for_termination()

    async def wait_started(self) -> None:
        """Await until the gRPC server is listening."""
        await self._started_event.wait()

    async def stop(self, grace: float | None = 5.0) -> None:
        """Gracefully stop the gRPC server."""
        _logger.info("[gRPC] server stopping")
        if self._health_servicer is not None:
            try:
                await self._health_servicer.enter_graceful_shutdown()
            except Exception:
                pass
        await self.grpc_server.stop(grace=grace)


__all__ = ["Server"]
