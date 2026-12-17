"""Tests for kratos.metadata and middleware.metadata (including PathEscape parity)."""

from __future__ import annotations

import asyncio

import pytest

from kratos import metadata, middleware, transport
from kratos.middleware.metadata import decode_value, encode_value, needs_escape
from kratos.transport.http.transport import HTTPTransport


def test_metadata_basic_operations() -> None:
    md = metadata.Metadata({"X-Md-Global-Uid": "100"})
    assert md.get("x-md-global-uid") == "100"
    md.add("X-Md-Global-Uid", "200")
    assert md.values("x-md-global-uid") == ["100", "200"]
    md.set("x-md-global-uid", "300")
    assert md.values("x-md-global-uid") == ["300"]
    # Empty key or value ignored by set()
    md.set("", "abc")
    md.set("k", "")
    assert "k" not in md

    cloned = md.clone()
    cloned.add("x-md-global-uid", "400")
    assert md.values("x-md-global-uid") == ["300"]


async def test_metadata_contextvars_isolation_across_tasks() -> None:
    async def worker(uid: str) -> tuple[str, str]:
        with metadata.append_to_client_context("x-md-global-uid", uid):
            await asyncio.sleep(0.01)
            cur = metadata.from_client_context()
            assert cur is not None
            return uid, cur.get("x-md-global-uid")

    results = await asyncio.gather(worker("u1"), worker("u2"), worker("u3"))
    assert results == [("u1", "u1"), ("u2", "u2"), ("u3", "u3")]
    assert metadata.from_client_context() is None


def test_metadata_path_escape_parity_with_go_kratos() -> None:
    assert not needs_escape("plain-ascii_123/a?b=1")
    assert encode_value("plain-ascii_123/a?b=1") == "plain-ascii_123/a?b=1"

    assert needs_escape("你好")
    assert encode_value("你好") == "%E4%BD%A0%E5%A5%BD"
    assert decode_value("%E4%BD%A0%E5%A5%BD") == "你好"

    # '%' itself must trigger escape and decode cleanly (and '/' escaped when PathEscape runs)
    raw = "你好%world/test+1"
    encoded = encode_value(raw)
    assert encoded == "%E4%BD%A0%E5%A5%BD%25world%2Ftest+1"
    assert decode_value(encoded) == raw


async def test_metadata_middleware_client_server_round_trip() -> None:
    captured_headers: list[tuple[str, list[str]]] = []

    async def inner(req: object) -> object:
        tr = transport.from_client_context()
        assert tr is not None
        captured_headers.extend(list(tr.request_header.items()))
        return "ok"

    client_mw = middleware.metadata.client(
        constants={"x-md-local-caller": "py-client"},
    )
    server_tr = HTTPTransport(endpoint="http://server", operation="/test/Op")
    server_tr.request_header.add("x-md-global-user", encode_value("张三"))
    server_tr.request_header.add("x-md-local-secret", "do-not-propagate")

    async def server_handler(_req: object) -> object:
        client_tr = HTTPTransport(endpoint="http://downstream", operation="/down/Op")
        with transport.client_transport_context(client_tr):
            with metadata.append_to_client_context("x-md-global-trace", "100%ok"):
                return await client_mw(inner)("req")

    server_mw = middleware.metadata.server()
    with transport.server_transport_context(server_tr):
        res = await server_mw(server_handler)("in")

    assert res == "ok"
    hdr_map = {k.lower(): vals for k, vals in captured_headers}
    assert hdr_map["x-md-local-caller"] == ["py-client"]
    assert hdr_map["x-md-global-trace"] == ["100%25ok"]
    assert hdr_map["x-md-global-user"] == ["%E5%BC%A0%E4%B8%89"]
    assert "x-md-local-secret" not in hdr_map
