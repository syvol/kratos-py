"""OpenTelemetry client & server tracing middlewares for kratos-py."""

from __future__ import annotations

from typing import Any

from kratos import errors, transport
from kratos.middleware.base import Handler, Middleware


class _HeaderSetter:
    """OpenTelemetry TextMapPropagator setter targeting kratos.transport.Header."""

    def set(self, carrier: transport.Header, key: str, value: str) -> None:
        carrier.set(key, value)


class _HeaderGetter:
    """OpenTelemetry TextMapPropagator getter reading kratos.transport.Header."""

    def get(self, carrier: transport.Header, key: str) -> list[str]:
        return carrier.values(key)

    def keys(self, carrier: transport.Header) -> list[str]:
        return carrier.keys()


_HEADER_SETTER = _HeaderSetter()
_HEADER_GETTER = _HeaderGetter()


def client(
    *,
    tracer: Any = None,
    tracer_name: str = "kratos-py",
    propagator: Any = None,
) -> Middleware:
    """Create an OpenTelemetry client tracing middleware.

    Requires optional dependency ``kratos-py[otel]``.
    """
    from opentelemetry import propagate, trace
    from opentelemetry.trace import SpanKind, Status, StatusCode

    resolved_tracer = tracer if tracer is not None else trace.get_tracer(tracer_name)
    resolved_propagator = propagator if propagator is not None else propagate.get_global_textmap()

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_client_context()
            span_name = tr.operation if tr is not None and tr.operation else "kratos.client"
            attrs: dict[str, Any] = {}
            if tr is not None:
                attrs["rpc.system"] = str(tr.kind)
                attrs["net.peer.name"] = tr.endpoint
                if tr.operation:
                    attrs["rpc.method"] = tr.operation

            with resolved_tracer.start_as_current_span(
                span_name,
                kind=SpanKind.CLIENT,
                attributes=attrs,
            ) as span:
                if tr is not None:
                    resolved_propagator.inject(tr.request_header, setter=_HEADER_SETTER)
                try:
                    return await handler(req)
                except BaseException as exc:
                    se = errors.from_error(exc)
                    if se is not None:
                        span.set_attribute("kratos.error.code", se.code)
                        if se.reason:
                            span.set_attribute("kratos.error.reason", se.reason)
                    span.record_exception(exc)
                    span.set_status(Status(StatusCode.ERROR, str(exc)))
                    raise

        return _inner

    return _mw


def server(
    *,
    tracer: Any = None,
    tracer_name: str = "kratos-py",
    propagator: Any = None,
) -> Middleware:
    """Create an OpenTelemetry server tracing middleware extracting W3C TraceContext.

    Requires optional dependency ``kratos-py[otel]``.
    """
    from opentelemetry import propagate, trace
    from opentelemetry.trace import SpanKind, Status, StatusCode

    resolved_tracer = tracer if tracer is not None else trace.get_tracer(tracer_name)
    resolved_propagator = propagator if propagator is not None else propagate.get_global_textmap()

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_server_context()
            span_name = tr.operation if tr is not None and tr.operation else "kratos.server"
            attrs: dict[str, Any] = {}
            parent_ctx = None
            if tr is not None:
                attrs["rpc.system"] = str(tr.kind)
                if tr.operation:
                    attrs["rpc.method"] = tr.operation
                parent_ctx = resolved_propagator.extract(tr.request_header, getter=_HEADER_GETTER)

            with resolved_tracer.start_as_current_span(
                span_name,
                context=parent_ctx,
                kind=SpanKind.SERVER,
                attributes=attrs,
            ) as span:
                try:
                    return await handler(req)
                except BaseException as exc:
                    se = errors.from_error(exc)
                    if se is not None:
                        span.set_attribute("kratos.error.code", se.code)
                        if se.reason:
                            span.set_attribute("kratos.error.reason", se.reason)
                    span.record_exception(exc)
                    span.set_status(Status(StatusCode.ERROR, str(exc)))
                    raise

        return _inner

    return _mw


__all__ = ["client", "server"]
