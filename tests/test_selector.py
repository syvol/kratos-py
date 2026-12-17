"""Tests for kratos.selector (Subset, WRR, P2C+EWMA, Random, Filters, Resolver)."""

from __future__ import annotations

import asyncio
import time

import pytest

from kratos import errors, registry, selector
from kratos.selector import filter as node_filter
from kratos.selector import p2c, random as rand_sel, wrr


def test_subset_deterministic_and_bounded() -> None:
    instances = [
        registry.ServiceInstance(id=f"id-{i}", name="svc", endpoints=[f"http://10.0.0.{i}:8000"])
        for i in range(50)
    ]
    sub1 = selector.subset("client-key-A", instances, 10)
    sub2 = selector.subset("client-key-A", instances, 10)
    assert len(sub1) == 10
    assert [x.id for x in sub1] == [x.id for x in sub2]
    assert len({x.id for x in sub1}) == 10
    # num <= 0 or >= len returns all
    assert len(selector.subset("k", instances, 0)) == 50
    assert len(selector.subset("k", instances, 100)) == 50


def test_wrr_smooth_weighted_sequence() -> None:
    sel = wrr.new()
    nodes = [
        selector.new_node(
            "http",
            "a:80",
            registry.ServiceInstance(id="a", name="s", metadata={"weight": "5"}),
        ),
        selector.new_node(
            "http",
            "b:80",
            registry.ServiceInstance(id="b", name="s", metadata={"weight": "1"}),
        ),
        selector.new_node(
            "http",
            "c:80",
            registry.ServiceInstance(id="c", name="s", metadata={"weight": "1"}),
        ),
    ]
    sel.apply(nodes)
    picks = [sel.select()[0].address for _ in range(7)]
    # Nginx smooth WRR for (5, 1, 1) -> a, a, b, a, c, a, a
    assert picks == ["a:80", "a:80", "b:80", "a:80", "c:80", "a:80", "a:80"]


def test_p2c_ewma_penalizes_failing_node() -> None:
    sel = p2c.new()
    n_good = selector.new_node("http", "good:80", registry.ServiceInstance(id="1", name="s"))
    n_bad = selector.new_node("http", "bad:80", registry.ServiceInstance(id="2", name="s"))
    sel.apply([n_good, n_bad])

    # Drive health down on bad:80 and keep good:80 healthy
    for _ in range(30):
        node, done = sel.select()
        if node.address == "bad:80":
            done(selector.DoneInfo(err=errors.service_unavailable("DOWN", "boom")))
        else:
            done(selector.DoneInfo(err=None))

    # Wait past the 5ms EWMA cached weight TTL so updated health/load takes effect
    time.sleep(0.01)

    counts = {"good:80": 0, "bad:80": 0}
    for _ in range(50):
        node, done = sel.select()
        counts[node.address] += 1
        done(selector.DoneInfo(err=None if node.address == "good:80" else errors.service_unavailable("DOWN", "")))

    assert counts["good:80"] > counts["bad:80"]


def test_node_filters_and_peer_context() -> None:
    sel = rand_sel.new()
    sel.apply(
        [
            selector.new_node(
                "http",
                "v1:80",
                registry.ServiceInstance(id="1", name="s", version="v1", metadata={"env": "canary"}),
            ),
            selector.new_node(
                "http",
                "v2:80",
                registry.ServiceInstance(id="2", name="s", version="v2", metadata={"env": "prod"}),
            ),
        ]
    )
    with selector.peer_context() as peer:
        picked, _ = sel.select(node_filters=[node_filter.version("v2")])
        assert picked.address == "v2:80"
        assert peer.node is picked

    with pytest.raises(errors.Error) as exc_info:
        sel.select(node_filters=[node_filter.version("v999")])
    assert exc_info.value.code == 503


async def test_resolver_live_updates_and_empty_protection() -> None:
    disc = registry.MemoryDiscovery(
        {
            "demo": [
                registry.ServiceInstance(id="1", name="demo", endpoints=["http://127.0.0.1:8001"]),
            ]
        }
    )
    sel = wrr.new()
    res = selector.Resolver(disc, "demo", "http", sel, insecure=True, subset_size=25)
    await res.start(block=True, timeout=1.0)
    try:
        n1, _ = sel.select()
        assert n1.address == "127.0.0.1:8001"

        # Empty update must NOT wipe out existing healthy nodes
        disc.set_service("demo", [])
        await asyncio.sleep(0.05)
        n2, _ = sel.select()
        assert n2.address == "127.0.0.1:8001"

        # Valid update replaces nodes
        disc.set_service(
            "demo",
            [registry.ServiceInstance(id="2", name="demo", endpoints=["http://127.0.0.1:8002"])],
        )
        await asyncio.sleep(0.05)
        n3, _ = sel.select()
        assert n3.address == "127.0.0.1:8002"
    finally:
        await res.close()
