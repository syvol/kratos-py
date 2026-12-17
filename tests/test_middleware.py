"""Tests for kratos.middleware and kratos.contrib.otel.tracing."""

from __future__ import annotations

import asyncio
import logging

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from kratos import errors, middleware, transport
from kratos.contrib.otel import tracing as otel_tracing
from kratos.transport.http.transport import HTTPTransport


async def test_middleware_chain_order() -> None:
    trace_order: list[str] = []

    def make_mw(tag: str) -> middleware.Middleware:
        def _mw(h: middleware.Handler) -> middleware.Handler:
            async def _inner(req: object) -> object:
                trace_order.append(f"before:{tag}")
                res = await h(req)
                trace_order.append(f"after:{tag}")
                return res

            return _inner

        return _mw

    async def base(req: object) -> object:
        trace_order.append("handler")
        return f"resp:{req}"

    chained = middleware.chain(make_mw("1"), make_mw("2"))(base)
    out = await chained("hi")
    assert out == "resp:hi"
    assert trace_order == ["before:1", "before:2", "handler", "after:2", "after:1"]


async def test_selector_middleware_matches() -> None:
    hits: list[str] = []

    def mark(h: middleware.Handler) -> middleware.Handler:
        async def _inner(req: object) -> object:
            tr = transport.from_client_context()
            assert tr is not None
            hits.append(tr.operation)
            return await h(req)

        return _inner

    mw = (
        middleware.selector.client(mark)
        .prefix("/admin.")
        .path("/svc.v1.S/Special")
        .regex(r"/svc\.v1\.S/Regex.*")
        .build()
    )

    async def ok(req: object) -> object:
        return req

    wrapped = mw(ok)
    for op in ["/admin.v1.A/Do", "/svc.v1.S/Special", "/svc.v1.S/Regex123", "/svc.v1.S/Other"]:
        tr = HTTPTransport(endpoint="http://x", operation=op)
        with transport.client_transport_context(tr):
            await wrapped("x")

    assert hits == ["/admin.v1.A/Do", "/svc.v1.S/Special", "/svc.v1.S/Regex123"]


async def test_recovery_middleware() -> None:
    mw = middleware.recovery.client()

    async def kratos_err(_req: object) -> object:
        raise errors.not_found("MISSING", "nope")

    async def boom(_req: object) -> object:
        raise ZeroDivisionError("div by zero")

    async def cancelled(_req: object) -> object:
        raise asyncio.CancelledError()

    with pytest.raises(errors.Error) as e1:
        await mw(kratos_err)("r")
    assert e1.value.code == 404 and e1.value.reason == "MISSING"

    with pytest.raises(errors.Error) as e2:
        await mw(boom)("r")
    assert e2.value.code == 500 and e2.value.reason == "RECOVERY"
    assert isinstance(e2.value.cause, ZeroDivisionError)

    with pytest.raises(asyncio.CancelledError):
        await mw(cancelled)("r")


async def test_logging_middleware_with_redacter(caplog: pytest.LogCaptureFixture) -> None:
    class SecretReq:
        def redact(self) -> str:
            return "<REDACTED>"

    log = logging.getLogger("test.kratos.logging")
    mw = middleware.logging.client(logger=log)

    async def ok(_req: object) -> object:
        return "done"

    tr = HTTPTransport(endpoint="http://x", operation="/demo.v1.Demo/Secret")
    with caplog.at_level(logging.INFO, logger="test.kratos.logging"):
        with transport.client_transport_context(tr):
            assert await mw(ok)(SecretReq()) == "done"

    assert any(
        getattr(rec, "operation", None) == "/demo.v1.Demo/Secret"
        and getattr(rec, "req_args", None) == "<REDACTED>"
        for rec in caplog.records
    )


async def test_circuitbreaker_opens_on_503() -> None:
    # Deterministic RNG returning 0.0 so any positive drop_ratio rejects immediately
    breaker_mw = middleware.circuitbreaker.client(
        breaker_factory=lambda: middleware.circuitbreaker.SREBreaker(
            failure_ratio=0.5,
            request=5,
            bucket=5,
            window=5.0,
            rng=lambda: 0.0,
        )
    )

    async def failing(_req: object) -> object:
        raise errors.service_unavailable("BACKEND_DOWN", "down")

    tr = HTTPTransport(endpoint="http://x", operation="/svc/Op")
    with transport.client_transport_context(tr):
        for _ in range(5):
            with pytest.raises(errors.Error) as exc:
                await breaker_mw(failing)("r")
            assert exc.value.reason == "BACKEND_DOWN"

        # 6th call exceeds threshold (total=5 >= request=5, successes=0) -> rejected by circuit breaker
        with pytest.raises(errors.Error) as exc:
            await breaker_mw(failing)("r")
        assert exc.value.code == 503
        assert exc.value.reason == "CIRCUITBREAKER"


async def test_otel_tracing_client_middleware() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("test")

    mw = otel_tracing.client(tracer=tracer, propagator=TraceContextTextMapPropagator())
    tr = HTTPTransport(endpoint="http://backend:8000", operation="/testservice.v1.TestService/GetItem")

    async def handler(_req: object) -> object:
        assert tr.request_header.get("traceparent").startswith("00-")
        return "ok"

    with transport.client_transport_context(tr):
        assert await mw(handler)("req") == "ok"

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    assert spans[0].name == "/testservice.v1.TestService/GetItem"
    assert spans[0].attributes["rpc.system"] == "http"
