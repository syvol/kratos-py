"""Unit and end-to-end tests for kratos.contrib.registry.kubernetes.KubeDiscovery."""

from __future__ import annotations

import asyncio
import json
import pathlib
from collections.abc import AsyncIterator, Callable
from typing import Any
from urllib.parse import urlparse

import grpc.aio
import httpx
import pytest

from kratos import registry, selector
from kratos.contrib.registry import (
    KubeDiscovery,
    KubeResolverDiscovery,
    KubeTarget,
    endpoints_to_instances,
    endpointslices_to_instances,
    parse_kube_target,
)
from kratos.selector import filter as node_filter
from kratos.selector.resolver import Resolver
from kratos.transport import grpc as kgrpc, http


class _ChunkedAsyncStream(httpx.AsyncByteStream):
    """httpx.AsyncByteStream wrapper over an async generator for MockTransport streaming responses."""

    def __init__(self, gen_fn: Callable[[], AsyncIterator[bytes]]) -> None:
        self._gen_fn = gen_fn
        self._gen: AsyncIterator[bytes] | None = None

    async def __aiter__(self) -> AsyncIterator[bytes]:
        self._gen = self._gen_fn()
        async for chunk in self._gen:
            yield chunk

    async def aclose(self) -> None:
        if self._gen is not None:
            aclose_fn = getattr(self._gen, "aclose", None)
            if aclose_fn is not None:
                await aclose_fn()


def _ndjson_line(obj: dict[str, Any]) -> bytes:
    return (json.dumps(obj) + "\n").encode("utf-8")


def test_parse_kube_target() -> None:
    assert parse_kube_target("my-svc", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="default",
        port_hint=None,
    )
    assert parse_kube_target("my-svc:9000", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="default",
        port_hint=9000,
    )
    assert parse_kube_target("my-svc:grpc", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="default",
        port_hint="grpc",
    )
    assert parse_kube_target("my-svc.prod:9000", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="prod",
        port_hint=9000,
    )
    assert parse_kube_target("my-svc.prod.svc.cluster.local:grpc", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="prod",
        port_hint="grpc",
    )
    assert parse_kube_target("prod/my-svc:9000", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="prod",
        port_hint=9000,
    )
    assert parse_kube_target("kubernetes://my-svc.prod:grpc", default_namespace="default") == KubeTarget(
        service="my-svc",
        namespace="prod",
        port_hint="grpc",
    )

    assert http.parse_target("kubernetes://my-svc.prod:http", insecure=True) == http.Target(
        scheme="kubernetes",
        authority="",
        endpoint="my-svc.prod:http",
    )
    assert http.parse_target("kubernetes://prod/my-svc:9000", insecure=True) == http.Target(
        scheme="kubernetes",
        authority="",
        endpoint="prod/my-svc:9000",
    )

    # Strictly reject three-slash kubernetes:/// and non-kubernetes schemes
    with pytest.raises(ValueError):
        parse_kube_target("kubernetes:///my-svc.prod:grpc")
    with pytest.raises(ValueError):
        parse_kube_target("discovery:///prod/my-svc:9000")
    with pytest.raises(ValueError):
        http.parse_target("kubernetes:///my-svc.prod:grpc", insecure=True)
    with pytest.raises(ValueError):
        kgrpc.ClientChannel("kubernetes:///my-svc.prod:grpc")

    with pytest.raises(ValueError):
        parse_kube_target("")
    with pytest.raises(ValueError):
        parse_kube_target("prod/")
    with pytest.raises(ValueError):
        parse_kube_target("/my-svc")
    with pytest.raises(ValueError):
        parse_kube_target("a/b/c")
    with pytest.raises(ValueError):
        http.parse_target("kubernetes://", insecure=True)
    with pytest.raises(ValueError):
        http.parse_target("kubernetes:///", insecure=True)


async def test_kubernetes_scheme_auto_instantiates_kube_discovery(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    monkeypatch.delenv("KUBERNETES_SERVICE_PORT", raising=False)

    # Without KUBERNETES_SERVICE_HOST, omitting discovery on kubernetes:// invokes KubeDiscovery()
    with pytest.raises(ValueError, match="KUBERNETES_SERVICE_HOST"):
        kgrpc.ClientChannel("kubernetes://order-service.prod:grpc")
    with pytest.raises(ValueError, match="KUBERNETES_SERVICE_HOST"):
        http.Client("kubernetes://order-service.prod:http")

    # Generic discovery:/// still requires an explicit discovery instance
    with pytest.raises(ValueError, match="requires a discovery instance"):
        kgrpc.ClientChannel("discovery:///order-service")
    with pytest.raises(ValueError, match="requires a discovery instance"):
        http.Client("discovery:///order-service")

    # KubeDiscovery must be paired with kubernetes://, not discovery:///
    async with KubeDiscovery(api_server="http://127.0.0.1:8001") as kube_disc:
        with pytest.raises(ValueError, match="kubernetes://"):
            kgrpc.ClientChannel("discovery:///order-service", discovery=kube_disc)
        with pytest.raises(ValueError, match="kubernetes://"):
            http.Client("discovery:///order-service", discovery=kube_disc)

    # With in-cluster env vars, both clients construct an owned KubeDiscovery and close it cleanly
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT", "6443")
    ch = kgrpc.ClientChannel("kubernetes://order-service.prod:grpc")
    assert ch._owned_discovery is not None
    await ch.close()

    cli = http.Client("kubernetes://order-service.prod:http")
    assert cli._owned_discovery is not None
    await cli.close()


async def test_kube_endpoints_get_watch_and_410_gone_recovery(tmp_path: pathlib.Path) -> None:
    token_file = tmp_path / "token"
    token_file.write_text("token-v1\n", encoding="utf-8")

    seen_auth_headers: list[tuple[str, str]] = []
    watch_calls = 0
    list_calls = 0
    watch_2_started = asyncio.Event()
    release_watch_2 = asyncio.Event()

    def make_endpoints(rv: str, ips: list[tuple[str, str, str]]) -> dict[str, Any]:
        return {
            "kind": "Endpoints",
            "metadata": {"name": "order-service", "namespace": "prod", "resourceVersion": rv},
            "subsets": [
                {
                    "addresses": [
                        {
                            "ip": ip,
                            "nodeName": node,
                            "targetRef": {"kind": "Pod", "name": pod, "uid": f"uid-{pod}"},
                        }
                        for ip, pod, node in ips
                    ],
                    "notReadyAddresses": [
                        {
                            "ip": "10.0.0.99",
                            "nodeName": "node-bad",
                            "targetRef": {"kind": "Pod", "name": "order-not-ready", "uid": "uid-bad"},
                        }
                    ],
                    "ports": [
                        {"name": "grpc", "port": 9000, "protocol": "TCP"},
                        {"name": "http", "port": 8000, "protocol": "TCP"},
                        {"name": "metrics", "port": 9100, "protocol": "UDP"},
                    ],
                }
            ],
        }

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal watch_calls, list_calls
        auth = request.headers.get("Authorization", "")
        params = dict(request.url.params)
        path = request.url.path

        if path == "/api/v1/namespaces/prod/endpoints/missing-svc":
            return httpx.Response(404, json={"kind": "Status", "code": 404})

        if path == "/api/v1/namespaces/prod/endpoints/order-service":
            seen_auth_headers.append(("get", auth))
            ep = make_endpoints("10", [("10.0.0.1", "pod-1", "node-1"), ("fd00::1", "pod-v6", "node-2")])
            return httpx.Response(200, json=ep)

        if path == "/api/v1/namespaces/prod/endpoints":
            assert params.get("fieldSelector") == "metadata.name=order-service"
            if params.get("watch") != "true":
                list_calls += 1
                seen_auth_headers.append((f"list-{list_calls}", auth))
                if list_calls == 1:
                    ep1 = make_endpoints("10", [("10.0.0.1", "pod-1", "node-1")])
                    return httpx.Response(
                        200,
                        json={"metadata": {"resourceVersion": "10"}, "items": [ep1]},
                    )
                ep3 = make_endpoints(
                    "20",
                    [
                        ("10.0.0.1", "pod-1", "node-1"),
                        ("fd00::2", "pod-2", "node-2"),
                        ("10.0.0.3", "pod-3", "node-3"),
                    ],
                )
                return httpx.Response(
                    200,
                    json={"metadata": {"resourceVersion": "20"}, "items": [ep3]},
                )

            # Watch requests
            watch_calls += 1
            seen_auth_headers.append((f"watch-{watch_calls}", auth))
            assert params.get("allowWatchBookmarks") == "true"

            if watch_calls == 1:
                assert params.get("resourceVersion") == "10"

                async def stream_1() -> AsyncIterator[bytes]:
                    # 1. Scale 1 -> 2 pods (including IPv6 address)
                    ep2 = make_endpoints(
                        "11",
                        [("10.0.0.1", "pod-1", "node-1"), ("fd00::2", "pod-2", "node-2")],
                    )
                    yield _ndjson_line({"type": "MODIFIED", "object": ep2})
                    # 2. Bookmark updates rv without emitting duplicate update
                    yield _ndjson_line(
                        {
                            "type": "BOOKMARK",
                            "object": {"metadata": {"name": "order-service", "resourceVersion": "12"}},
                        }
                    )
                    # 3. Rotate projected ServiceAccount token before triggering 410 Gone
                    token_file.write_text("token-v2\n", encoding="utf-8")
                    yield _ndjson_line(
                        {
                            "type": "ERROR",
                            "object": {
                                "kind": "Status",
                                "status": "Failure",
                                "reason": "Expired",
                                "code": 410,
                            },
                        }
                    )

                return httpx.Response(200, stream=_ChunkedAsyncStream(stream_1))

            # Second watch after automatic 410 Gone re-LIST
            assert params.get("resourceVersion") == "20"
            watch_2_started.set()

            async def stream_2() -> AsyncIterator[bytes]:
                await release_watch_2.wait()
                if False:  # pragma: no cover
                    yield b""

            return httpx.Response(200, stream=_ChunkedAsyncStream(stream_2))

        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    assert KubeResolverDiscovery is KubeDiscovery

    async with KubeDiscovery(
        api_server="https://kube-api.test",
        namespace="prod",
        token_file=token_file,
        resource="endpoints",
        resync_backoff=0.05,
        httpx_transport=httpx.MockTransport(handler),
    ) as disc:
        assert isinstance(disc, registry.Discovery)

        # 404 returns empty list
        assert await disc.get_service("missing-svc") == []

        # get_service parses named grpc/http ports, IPv6 brackets, metadata, ignores notReady & UDP
        got = await disc.get_service("order-service")
        assert len(got) == 2
        by_id = {ins.id: ins for ins in got}
        assert by_id["uid-pod-1"].endpoints == ["grpc://10.0.0.1:9000", "http://10.0.0.1:8000"]
        assert by_id["uid-pod-1"].metadata == {"namespace": "prod", "node": "node-1", "pod": "pod-1"}
        assert by_id["uid-pod-v6"].endpoints == ["grpc://[fd00::1]:9000", "http://[fd00::1]:8000"]

        # Watch lifecycle: LIST -> MODIFIED -> BOOKMARK -> ERROR(410) -> re-LIST(token-v2) -> watch-2
        watcher = await disc.watch("order-service.prod")
        assert isinstance(watcher, registry.Watcher)

        batch_1 = await asyncio.wait_for(watcher.next(), timeout=2.0)
        assert [ins.id for ins in batch_1] == ["uid-pod-1"]

        batch_2 = await asyncio.wait_for(watcher.next(), timeout=2.0)
        assert [ins.id for ins in batch_2] == ["uid-pod-1", "uid-pod-2"]
        assert batch_2[1].endpoints == ["grpc://[fd00::2]:9000", "http://[fd00::2]:8000"]

        batch_3 = await asyncio.wait_for(watcher.next(), timeout=2.0)
        assert [ins.id for ins in batch_3] == ["uid-pod-1", "uid-pod-2", "uid-pod-3"]

        await asyncio.wait_for(watch_2_started.wait(), timeout=2.0)
        await watcher.stop()

    # Verify token rotation picked up dynamically between LIST/WATCH #1 and #2
    auth_map = dict(seen_auth_headers)
    assert auth_map["list-1"] == "Bearer token-v1"
    assert auth_map["watch-1"] == "Bearer token-v1"
    assert auth_map["list-2"] == "Bearer token-v2"
    assert auth_map["watch-2"] == "Bearer token-v2"


async def test_kube_endpointslices_multi_slice_aggregation_and_zone_metadata() -> None:
    slice_a = {
        "metadata": {
            "name": "payment-slice-a",
            "namespace": "prod",
            "resourceVersion": "100",
            "labels": {"kubernetes.io/service-name": "payment"},
        },
        "addressType": "IPv4",
        "endpoints": [
            {
                "addresses": ["10.1.0.1"],
                "conditions": {"ready": True, "serving": True, "terminating": False},
                "nodeName": "node-a1",
                "zone": "zone-a",
                "targetRef": {"kind": "Pod", "name": "payment-a1", "uid": "uid-a1"},
            },
            {
                "addresses": ["10.1.0.2"],
                "conditions": {"ready": False, "terminating": False},
                "nodeName": "node-a2",
                "zone": "zone-a",
                "targetRef": {"kind": "Pod", "name": "payment-unready", "uid": "uid-unready"},
            },
            {
                "addresses": ["10.1.0.3"],
                "conditions": {"ready": True, "terminating": True},
                "nodeName": "node-a3",
                "zone": "zone-a",
                "targetRef": {"kind": "Pod", "name": "payment-term", "uid": "uid-term"},
            },
        ],
        "ports": [
            {"name": "rpc", "port": 9000, "protocol": "TCP", "appProtocol": "kubernetes.io/h2c"},
            {"name": "web", "port": 8080, "protocol": "TCP", "appProtocol": "http"},
        ],
    }

    slice_b = {
        "metadata": {
            "name": "payment-slice-b",
            "namespace": "prod",
            "resourceVersion": "101",
            "labels": {"kubernetes.io/service-name": "payment"},
        },
        "addressType": "IPv4",
        "endpoints": [
            {
                "addresses": ["10.2.0.1"],
                "conditions": {"ready": True},
                "nodeName": "node-b1",
                "zone": "zone-b",
                "targetRef": {"kind": "Pod", "name": "payment-b1", "uid": "uid-b1"},
            }
        ],
        "ports": [
            {"name": "rpc", "port": 9000, "protocol": "TCP", "appProtocol": "kubernetes.io/h2c"},
            {"name": "web", "port": 8080, "protocol": "TCP", "appProtocol": "http"},
        ],
    }

    delete_trigger = asyncio.Event()
    keep_open = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        assert request.url.path == "/apis/discovery.k8s.io/v1/namespaces/prod/endpointslices"
        assert params.get("labelSelector") == "kubernetes.io/service-name=payment"

        if params.get("watch") != "true":
            return httpx.Response(
                200,
                json={"metadata": {"resourceVersion": "101"}, "items": [slice_a, slice_b]},
            )

        async def watch_stream() -> AsyncIterator[bytes]:
            await delete_trigger.wait()
            yield _ndjson_line(
                {
                    "type": "DELETED",
                    "object": {
                        "metadata": {
                            "name": "payment-slice-b",
                            "namespace": "prod",
                            "resourceVersion": "102",
                        }
                    },
                }
            )
            await keep_open.wait()

        return httpx.Response(200, stream=_ChunkedAsyncStream(watch_stream))

    async with KubeDiscovery(
        api_server="https://kube-api.test",
        namespace="prod",
        token="static-tok",
        resource="endpointslices",
        resync_backoff=0.05,
        httpx_transport=httpx.MockTransport(handler),
    ) as disc:
        # 1. get_service aggregates both slices and filters out ready=False & terminating=True
        direct = await disc.get_service("payment")
        assert [ins.id for ins in direct] == ["uid-a1", "uid-b1"]
        assert direct[0].endpoints == ["grpc://10.1.0.1:9000", "http://10.1.0.1:8080"]
        assert direct[0].metadata["zone"] == "zone-a"
        assert direct[1].metadata["zone"] == "zone-b"

        # 2. Verify selector.filter.metadata("zone", "zone-a") routes strictly to zone-a
        sel = selector.wrr.new_builder().build()
        resolver = Resolver(disc, "payment.prod", "grpc", sel, insecure=True)
        await resolver.start(block=True, timeout=2.0)
        try:
            picked_addrs = set()
            for _ in range(10):
                node, done = sel.select(node_filters=[node_filter.metadata("zone", "zone-a")])
                picked_addrs.add(node.address)
                done(selector.DoneInfo())
            assert picked_addrs == {"10.1.0.1:9000"}
        finally:
            await resolver.close()

        # 3. Watch DELETED of slice-b preserves slice-a
        watcher = await disc.watch("payment")
        initial = await asyncio.wait_for(watcher.next(), timeout=2.0)
        assert [ins.id for ins in initial] == ["uid-a1", "uid-b1"]

        delete_trigger.set()
        after_delete = await asyncio.wait_for(watcher.next(), timeout=2.0)
        assert [ins.id for ins in after_delete] == ["uid-a1"]
        assert after_delete[0].metadata["zone"] == "zone-a"
        await watcher.stop()


def test_unnamed_ports_emit_default_schemes() -> None:
    ep = {
        "metadata": {"name": "generic-svc", "namespace": "default"},
        "subsets": [
            {
                "addresses": [{"ip": "10.0.0.5", "targetRef": {"uid": "u1", "name": "p1"}}],
                "ports": [{"port": 7000, "protocol": "TCP"}],
            }
        ],
    }
    instances = endpoints_to_instances(ep)
    assert len(instances) == 1
    assert instances[0].endpoints == ["grpc://10.0.0.5:7000", "http://10.0.0.5:7000"]

    es = {
        "metadata": {"name": "generic-svc-1", "namespace": "default", "labels": {"kubernetes.io/service-name": "generic-svc"}},
        "endpoints": [{"addresses": ["10.0.0.5"], "conditions": {"ready": True}}],
        "ports": [{"port": 7000}],
    }
    slice_instances = endpointslices_to_instances([es])
    assert len(slice_instances) == 1
    assert slice_instances[0].endpoints == ["grpc://10.0.0.5:7000", "http://10.0.0.5:7000"]


async def test_kube_discovery_e2e_with_real_grpc_servers(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_grpc = generated_protos["pb2_grpc"]

    def make_servicer(pod_label: str) -> Any:
        class _Servicer(pb2_grpc.TestServiceServicer):
            async def GetItem(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
                return pb2.GetItemReply(item=pb2.Item(id=request.id, name=pod_label))

        return _Servicer()

    srv1 = kgrpc.Server(address="127.0.0.1:0")
    srv2 = kgrpc.Server(address="127.0.0.1:0")
    pb2_grpc.add_TestServiceServicer_to_server(make_servicer("pod-1"), srv1)
    pb2_grpc.add_TestServiceServicer_to_server(make_servicer("pod-2"), srv2)

    port1 = urlparse(srv1.endpoint()).port
    port2 = urlparse(srv2.endpoint()).port
    assert port1 is not None and port2 is not None

    task1 = asyncio.create_task(srv1.start())
    task2 = asyncio.create_task(srv2.start())
    await asyncio.gather(srv1.wait_started(), srv2.wait_started())

    keep_watch_open = asyncio.Event()

    async def kube_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/namespaces/prod/endpoints"
        assert request.url.params.get("fieldSelector") == "metadata.name=testservice"

        ep_obj = {
            "kind": "Endpoints",
            "metadata": {"name": "testservice", "namespace": "prod", "resourceVersion": "50"},
            "subsets": [
                {
                    "addresses": [
                        {"ip": "127.0.0.1", "targetRef": {"kind": "Pod", "name": "ts-pod-1", "uid": "uid-1"}}
                    ],
                    "ports": [
                        {"name": "grpc", "port": port1, "protocol": "TCP"},
                        {"name": "http", "port": 18081, "protocol": "TCP"},
                    ],
                },
                {
                    "addresses": [
                        {"ip": "127.0.0.1", "targetRef": {"kind": "Pod", "name": "ts-pod-2", "uid": "uid-2"}}
                    ],
                    "ports": [
                        {"name": "grpc", "port": port2, "protocol": "TCP"},
                        {"name": "http", "port": 18082, "protocol": "TCP"},
                    ],
                },
            ],
        }

        if request.url.params.get("watch") != "true":
            return httpx.Response(200, json={"metadata": {"resourceVersion": "50"}, "items": [ep_obj]})

        async def idle_stream() -> AsyncIterator[bytes]:
            await keep_watch_open.wait()
            if False:  # pragma: no cover
                yield b""

        return httpx.Response(200, stream=_ChunkedAsyncStream(idle_stream))

    try:
        async with KubeDiscovery(
            api_server="https://kube-api.test",
            token="test-token",
            resource="endpoints",
            httpx_transport=httpx.MockTransport(kube_handler),
        ) as kube_disc:
            # 1. Two-slash kubernetes:// for gRPC
            async with kgrpc.ClientChannel(
                "kubernetes://testservice.prod:grpc",
                discovery=kube_disc,
                selector_builder=selector.wrr.new_builder(),
                block=True,
                timeout=3.0,
            ) as ch:
                stub = pb2_grpc.TestServiceStub(ch)
                hits: dict[str, int] = {"pod-1": 0, "pod-2": 0}
                for i in range(6):
                    rep = await stub.GetItem(pb2.GetItemRequest(id=str(i)))
                    hits[rep.item.name] += 1

                assert hits == {"pod-1": 3, "pod-2": 3}

            # 2. Two-slash kubernetes:// for HTTP
            http_hits: dict[int, int] = {18081: 0, 18082: 0}

            async def backend_http_handler(request: httpx.Request) -> httpx.Response:
                assert request.url.port in http_hits
                http_hits[request.url.port] += 1
                return httpx.Response(200, json={"ok": True})

            async with http.Client(
                "kubernetes://testservice.prod:http",
                discovery=kube_disc,
                selector_builder=selector.wrr.new_builder(),
                block=True,
                timeout=3.0,
                httpx_transport=httpx.MockTransport(backend_http_handler),
            ) as cli:
                for i in range(6):
                    resp = await cli.invoke("GET", f"/v1/items/{i}", None, dict)
                    assert resp == {"ok": True}
            assert http_hits == {18081: 3, 18082: 3}
    finally:
        keep_watch_open.set()
        await asyncio.gather(srv1.stop(), srv2.stop())
        await asyncio.gather(task1, task2)
