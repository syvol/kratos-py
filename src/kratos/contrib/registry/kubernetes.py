"""Zero-extra-dependency Kubernetes service discovery (Endpoints & EndpointSlices).

Implements Kratos's ``Discovery`` / ``Watcher`` protocols directly over the Kubernetes
API Server HTTP/JSON + NDJSON Watch API using ``httpx.AsyncClient``, analogous to
``sercand/kuberesolver`` in the Go gRPC ecosystem.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import ssl
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import httpx

from kratos.registry.base import ServiceInstance

_logger = logging.getLogger("kratos.contrib.registry.kubernetes")

SA_TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"
SA_CA_CERT_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
SA_NAMESPACE_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

ResourceKind = Literal["endpoints", "endpointslices"]


@dataclass(frozen=True)
class KubeTarget:
    """Parsed Kubernetes discovery target."""

    service: str
    namespace: str
    port_hint: int | str | None = None


def parse_kube_target(target: str, default_namespace: str = "default") -> KubeTarget:
    """Parse a Kratos ``kubernetes://`` target into a :class:`KubeTarget`.

    Supported forms:

    - ``"kubernetes://my-svc"`` / ``"my-svc"``
    - ``"kubernetes://my-svc:9000"`` / ``"my-svc:9000"``
    - ``"kubernetes://my-svc:grpc"`` / ``"my-svc:grpc"``
    - ``"kubernetes://my-svc.prod:9000"`` / ``"my-svc.prod:9000"``
    - ``"kubernetes://my-svc.prod.svc.cluster.local:grpc"``
    - ``"kubernetes://prod/my-svc:9000"`` / ``"prod/my-svc:9000"``
    """
    raw = target.strip()
    if raw.startswith("kubernetes://"):
        raw = raw[len("kubernetes://") :].strip()
        if raw.startswith("/"):
            raise ValueError(
                f"Invalid Kubernetes discovery target {target!r}: expected 'kubernetes://<target>'"
            )
    elif "://" in raw:
        raise ValueError(
            f"Invalid Kubernetes discovery target {target!r}: expected 'kubernetes://<target>'"
        )
    if not raw:
        raise ValueError("Kubernetes discovery target cannot be empty")

    port_hint: int | str | None = None
    host_part = raw
    if ":" in raw:
        host_part, raw_port = raw.rsplit(":", 1)
        raw_port = raw_port.strip()
        if raw_port:
            if raw_port.isdigit():
                parsed_port = int(raw_port)
                if parsed_port <= 0:
                    raise ValueError(f"Invalid port in Kubernetes discovery target {target!r}")
                port_hint = parsed_port
            else:
                port_hint = raw_port

    host_part = host_part.strip()
    if not host_part:
        raise ValueError(f"Invalid Kubernetes discovery target {target!r}: missing service name")

    if "/" in host_part:
        slash_parts = host_part.split("/")
        if len(slash_parts) != 2:
            raise ValueError(f"Invalid Kubernetes discovery target {target!r}")
        ns = slash_parts[0].strip()
        svc = slash_parts[1].strip()
        if not ns or not svc:
            raise ValueError(f"Invalid Kubernetes discovery target {target!r}")
        return KubeTarget(service=svc, namespace=ns, port_hint=port_hint)

    if "." in host_part:
        parts = [p.strip() for p in host_part.split(".")]
        svc = parts[0]
        ns = parts[1] if len(parts) > 1 and parts[1] else default_namespace
        if not svc:
            raise ValueError(f"Invalid Kubernetes discovery target {target!r}")
        return KubeTarget(service=svc, namespace=ns, port_hint=port_hint)

    return KubeTarget(service=host_part, namespace=default_namespace, port_hint=port_hint)


def _format_host_port(ip: str, port: int) -> str:
    """Format an IPv4/IPv6 address with port, bracketing IPv6 literals."""
    ip = ip.strip()
    if ":" in ip and not (ip.startswith("[") and ip.endswith("]")):
        return f"[{ip}]:{port}"
    return f"{ip}:{port}"


def _scheme_from_token(token: str | None) -> str | None:
    if not token:
        return None
    t = token.strip().lower()
    if not t:
        return None
    if t in {"grpcs", "grpc-tls", "grpc-ssl"} or t.startswith("grpcs-"):
        return "grpcs"
    if t in {"grpc", "kubernetes.io/h2c", "h2c", "http2", "h2"} or t.startswith("grpc-"):
        return "grpc"
    if t in {"https", "http-tls", "http-ssl"} or t.startswith("https-"):
        return "https"
    if t == "http" or t.startswith("http-"):
        return "http"
    return None


def _infer_port_schemes(
    port_name: str | None,
    app_protocol: str | None,
    default_schemes: Sequence[str],
) -> tuple[str, ...]:
    """Infer Kratos endpoint URI schemes from Kubernetes port ``appProtocol`` / ``name``."""
    scheme = _scheme_from_token(app_protocol) or _scheme_from_token(port_name)
    if scheme is not None:
        return (scheme,)
    return tuple(default_schemes)


def _port_matches_hint(port_num: int, port_name: str, port_hint: int | str | None) -> bool:
    if port_hint is None:
        return True
    if isinstance(port_hint, int):
        return port_num == port_hint
    return port_name.lower() == port_hint.lower()


def _append_unique(items: list[str], value: str) -> None:
    if value not in items:
        items.append(value)


def _instances_equal(a: Sequence[ServiceInstance], b: Sequence[ServiceInstance]) -> bool:
    if len(a) != len(b):
        return False
    return all(x.equal(y) for x, y in zip(a, b, strict=True))


def endpoints_to_instances(
    ep_obj: Mapping[str, Any],
    *,
    default_schemes: Sequence[str] = ("grpc", "http"),
    port_hint: int | str | None = None,
) -> list[ServiceInstance]:
    """Convert a Kubernetes ``v1/Endpoints`` object into Kratos :class:`ServiceInstance` list.

    Only ready ``subsets[*].addresses`` are included; ``notReadyAddresses`` are ignored.
    """
    meta = ep_obj.get("metadata") or {}
    svc_name = str(meta.get("name") or "")
    namespace = str(meta.get("namespace") or "")
    subsets = ep_obj.get("subsets") or []

    by_id: dict[str, ServiceInstance] = {}

    for subset in subsets:
        if not isinstance(subset, Mapping):
            continue
        addresses = subset.get("addresses") or []
        ports = subset.get("ports") or []
        if not addresses:
            continue

        matched_ports: list[tuple[int, tuple[str, ...]]] = []
        if ports:
            for p in ports:
                if not isinstance(p, Mapping):
                    continue
                proto = str(p.get("protocol") or "TCP").upper()
                if proto != "TCP":
                    continue
                raw_port = p.get("port")
                if not isinstance(raw_port, int) or raw_port <= 0:
                    continue
                port_name = str(p.get("name") or "")
                app_protocol = p.get("appProtocol")
                if not _port_matches_hint(raw_port, port_name, port_hint):
                    continue
                schemes = _infer_port_schemes(
                    port_name,
                    str(app_protocol) if app_protocol is not None else None,
                    default_schemes,
                )
                matched_ports.append((raw_port, schemes))
        elif isinstance(port_hint, int) and port_hint > 0:
            matched_ports.append((port_hint, tuple(default_schemes)))

        if not matched_ports:
            continue

        for addr in addresses:
            if not isinstance(addr, Mapping):
                continue
            ip = str(addr.get("ip") or "").strip()
            if not ip:
                continue

            target_ref = addr.get("targetRef") or {}
            uid = str(target_ref.get("uid") or "") if isinstance(target_ref, Mapping) else ""
            pod_name = str(target_ref.get("name") or "") if isinstance(target_ref, Mapping) else ""
            node_name = str(addr.get("nodeName") or "")
            hostname = str(addr.get("hostname") or "")

            inst_id = uid or pod_name or ip
            inst = by_id.get(inst_id)
            if inst is None:
                md: dict[str, str] = {}
                if namespace:
                    md["namespace"] = namespace
                if node_name:
                    md["node"] = node_name
                if pod_name:
                    md["pod"] = pod_name
                if hostname:
                    md["hostname"] = hostname
                inst = ServiceInstance(
                    id=inst_id,
                    name=svc_name,
                    metadata=md,
                    endpoints=[],
                )
                by_id[inst_id] = inst

            for port_num, schemes in matched_ports:
                host_port = _format_host_port(ip, port_num)
                for scheme in schemes:
                    _append_unique(inst.endpoints, f"{scheme}://{host_port}")

    result = [ins for ins in by_id.values() if ins.endpoints]
    result.sort(key=lambda ins: (ins.id, ins.endpoints[0]))
    return result


def endpointslices_to_instances(
    slices: Sequence[Mapping[str, Any]],
    *,
    service_name: str = "",
    default_schemes: Sequence[str] = ("grpc", "http"),
    port_hint: int | str | None = None,
) -> list[ServiceInstance]:
    """Convert Kubernetes ``discovery.k8s.io/v1/EndpointSlice`` objects into :class:`ServiceInstance` list.

    Excludes endpoints with ``conditions.ready is False`` or ``conditions.terminating is True``.
    Extracts ``zone``, ``node``, ``pod``, and ``namespace`` into ``ServiceInstance.metadata``.
    """
    by_id: dict[str, ServiceInstance] = {}

    for slice_obj in slices:
        if not isinstance(slice_obj, Mapping):
            continue
        meta = slice_obj.get("metadata") or {}
        labels = meta.get("labels") or {}
        namespace = str(meta.get("namespace") or "")
        resolved_svc = (
            service_name
            or (str(labels.get("kubernetes.io/service-name") or "") if isinstance(labels, Mapping) else "")
            or str(meta.get("name") or "")
        )

        ports = slice_obj.get("ports") or []
        endpoints = slice_obj.get("endpoints") or []
        if not endpoints:
            continue

        matched_ports: list[tuple[int, tuple[str, ...]]] = []
        if ports:
            for p in ports:
                if not isinstance(p, Mapping):
                    continue
                proto = str(p.get("protocol") or "TCP").upper()
                if proto != "TCP":
                    continue
                raw_port = p.get("port")
                if not isinstance(raw_port, int) or raw_port <= 0:
                    continue
                port_name = str(p.get("name") or "")
                app_protocol = p.get("appProtocol")
                if not _port_matches_hint(raw_port, port_name, port_hint):
                    continue
                schemes = _infer_port_schemes(
                    port_name,
                    str(app_protocol) if app_protocol is not None else None,
                    default_schemes,
                )
                matched_ports.append((raw_port, schemes))
        elif isinstance(port_hint, int) and port_hint > 0:
            matched_ports.append((port_hint, tuple(default_schemes)))

        if not matched_ports:
            continue

        for ep in endpoints:
            if not isinstance(ep, Mapping):
                continue
            conditions = ep.get("conditions") or {}
            if isinstance(conditions, Mapping):
                if conditions.get("ready") is False:
                    continue
                if conditions.get("terminating") is True:
                    continue

            addresses = ep.get("addresses") or []
            if not addresses:
                continue

            target_ref = ep.get("targetRef") or {}
            uid = str(target_ref.get("uid") or "") if isinstance(target_ref, Mapping) else ""
            pod_name = str(target_ref.get("name") or "") if isinstance(target_ref, Mapping) else ""
            topology = ep.get("deprecatedTopology") or ep.get("topology") or {}
            node_name = str(
                ep.get("nodeName")
                or (topology.get("kubernetes.io/hostname") if isinstance(topology, Mapping) else "")
                or ""
            )
            zone = str(
                ep.get("zone")
                or (topology.get("topology.kubernetes.io/zone") if isinstance(topology, Mapping) else "")
                or ""
            )
            hostname = str(ep.get("hostname") or "")

            for raw_ip in addresses:
                ip = str(raw_ip or "").strip()
                if not ip:
                    continue

                inst_id = uid or pod_name or ip
                inst = by_id.get(inst_id)
                if inst is None:
                    md: dict[str, str] = {}
                    if namespace:
                        md["namespace"] = namespace
                    if zone:
                        md["zone"] = zone
                    if node_name:
                        md["node"] = node_name
                    if pod_name:
                        md["pod"] = pod_name
                    if hostname:
                        md["hostname"] = hostname
                    inst = ServiceInstance(
                        id=inst_id,
                        name=resolved_svc,
                        metadata=md,
                        endpoints=[],
                    )
                    by_id[inst_id] = inst
                else:
                    if zone and "zone" not in inst.metadata:
                        inst.metadata["zone"] = zone
                    if node_name and "node" not in inst.metadata:
                        inst.metadata["node"] = node_name
                    if pod_name and "pod" not in inst.metadata:
                        inst.metadata["pod"] = pod_name

                for port_num, schemes in matched_ports:
                    host_port = _format_host_port(ip, port_num)
                    for scheme in schemes:
                        _append_unique(inst.endpoints, f"{scheme}://{host_port}")

    result = [ins for ins in by_id.values() if ins.endpoints]
    result.sort(key=lambda ins: (ins.id, ins.endpoints[0]))
    return result


class _KubeWatcher:
    """Background Kubernetes LIST + streaming NDJSON Watch implementation."""

    def __init__(self, discovery: KubeDiscovery, service_name: str) -> None:
        self._discovery = discovery
        self._service_name = service_name
        self._target = parse_kube_target(service_name, default_namespace=discovery.default_namespace)
        self._queue: asyncio.Queue[list[ServiceInstance] | None] = asyncio.Queue()
        self._stopped = False
        self._has_emitted = False
        self._last_instances: list[ServiceInstance] = []
        self._task: asyncio.Task[None] = asyncio.create_task(
            self._run_loop(),
            name=f"kratos-kube-watch-{self._target.namespace}-{self._target.service}",
        )

    def _emit_if_changed(self, instances: list[ServiceInstance], *, allow_empty_initial: bool = False) -> None:
        if self._stopped:
            return
        if not self._has_emitted:
            if not instances and not allow_empty_initial:
                return
            self._has_emitted = True
            self._last_instances = list(instances)
            self._queue.put_nowait(list(instances))
            return

        if not _instances_equal(instances, self._last_instances):
            self._last_instances = list(instances)
            self._queue.put_nowait(list(instances))

    async def _list_initial(self) -> tuple[str, dict[str, Mapping[str, Any]]]:
        """Perform an initial LIST call and return (resourceVersion, slices_by_name)."""
        target = self._target
        client = self._discovery._client
        headers = self._discovery._auth_headers()
        slices_by_name: dict[str, Mapping[str, Any]] = {}

        if self._discovery._resource == "endpoints":
            url = f"/api/v1/namespaces/{target.namespace}/endpoints"
            params = {"fieldSelector": f"metadata.name={target.service}"}
            resp = await client.get(url, params=params, headers=headers)
            resp.raise_for_status()
            data = resp.json()
            rv = str((data.get("metadata") or {}).get("resourceVersion") or "")
            items = data.get("items")
            if isinstance(items, list):
                if items:
                    ep_obj = items[0]
                    instances = endpoints_to_instances(
                        ep_obj,
                        default_schemes=self._discovery._default_schemes,
                        port_hint=target.port_hint,
                    )
                else:
                    instances = []
            else:
                instances = endpoints_to_instances(
                    data,
                    default_schemes=self._discovery._default_schemes,
                    port_hint=target.port_hint,
                )
            self._emit_if_changed(instances)
            return rv, slices_by_name

        # endpointslices
        url = f"/apis/discovery.k8s.io/v1/namespaces/{target.namespace}/endpointslices"
        params = {"labelSelector": f"kubernetes.io/service-name={target.service}"}
        resp = await client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        data = resp.json()
        rv = str((data.get("metadata") or {}).get("resourceVersion") or "")
        items = data.get("items") or []
        for item in items:
            if isinstance(item, Mapping):
                name = str((item.get("metadata") or {}).get("name") or "")
                if name:
                    slices_by_name[name] = item
        instances = endpointslices_to_instances(
            list(slices_by_name.values()),
            service_name=target.service,
            default_schemes=self._discovery._default_schemes,
            port_hint=target.port_hint,
        )
        self._emit_if_changed(instances)
        return rv, slices_by_name

    async def _watch_once(
        self,
        resource_version: str,
        slices_by_name: dict[str, Mapping[str, Any]],
    ) -> tuple[str, str, int]:
        """Stream a single Watch request.

        Returns ``(action, latest_rv, event_count)`` where ``action`` is one of:
        ``"continue"`` (stream ended cleanly), ``"relist"`` (410 Gone / Expired),
        or ``"retry"`` (error requiring backoff + re-LIST).
        """
        target = self._target
        client = self._discovery._client
        headers = self._discovery._auth_headers()
        watch_timeout = httpx.Timeout(
            connect=self._discovery._request_timeout,
            read=None,
            write=self._discovery._request_timeout,
            pool=self._discovery._request_timeout,
        )

        if self._discovery._resource == "endpoints":
            url = f"/api/v1/namespaces/{target.namespace}/endpoints"
            params: dict[str, str] = {
                "fieldSelector": f"metadata.name={target.service}",
                "watch": "true",
                "allowWatchBookmarks": "true",
            }
        else:
            url = f"/apis/discovery.k8s.io/v1/namespaces/{target.namespace}/endpointslices"
            params = {
                "labelSelector": f"kubernetes.io/service-name={target.service}",
                "watch": "true",
                "allowWatchBookmarks": "true",
            }

        if resource_version:
            params["resourceVersion"] = resource_version
        if self._discovery._watch_timeout_seconds is not None:
            params["timeoutSeconds"] = str(self._discovery._watch_timeout_seconds)

        latest_rv = resource_version
        event_count = 0

        async with client.stream("GET", url, params=params, headers=headers, timeout=watch_timeout) as resp:
            if resp.status_code == 410:
                _logger.info(
                    "[kube discovery] watch returned HTTP 410 Gone for %s/%s; relisting",
                    target.namespace,
                    target.service,
                )
                return "relist", "", event_count
            resp.raise_for_status()

            async for raw_line in resp.aiter_lines():
                if self._stopped:
                    return "stop", latest_rv, event_count
                line = raw_line.strip()
                if not line:
                    continue
                event = json.loads(line)
                event_count += 1
                ev_type = str(event.get("type") or "").upper()
                obj = event.get("object") or {}

                if ev_type == "ERROR":
                    code = obj.get("code") if isinstance(obj, Mapping) else None
                    reason = str(obj.get("reason") or "") if isinstance(obj, Mapping) else ""
                    if code == 410 or reason == "Expired":
                        _logger.info(
                            "[kube discovery] watch event 410 Gone/Expired for %s/%s; relisting",
                            target.namespace,
                            target.service,
                        )
                        return "relist", "", event_count
                    _logger.warning(
                        "[kube discovery] watch ERROR event for %s/%s: %s",
                        target.namespace,
                        target.service,
                        obj,
                    )
                    return "retry", "", event_count

                if isinstance(obj, Mapping):
                    new_rv = (obj.get("metadata") or {}).get("resourceVersion")
                    if new_rv:
                        latest_rv = str(new_rv)

                if ev_type == "BOOKMARK":
                    continue

                if self._discovery._resource == "endpoints":
                    if ev_type in ("ADDED", "MODIFIED") and isinstance(obj, Mapping):
                        instances = endpoints_to_instances(
                            obj,
                            default_schemes=self._discovery._default_schemes,
                            port_hint=target.port_hint,
                        )
                        self._emit_if_changed(instances)
                    elif ev_type == "DELETED":
                        self._emit_if_changed([])
                else:
                    if isinstance(obj, Mapping):
                        slice_name = str((obj.get("metadata") or {}).get("name") or "")
                        if ev_type in ("ADDED", "MODIFIED") and slice_name:
                            slices_by_name[slice_name] = obj
                        elif ev_type == "DELETED" and slice_name:
                            slices_by_name.pop(slice_name, None)
                        instances = endpointslices_to_instances(
                            list(slices_by_name.values()),
                            service_name=target.service,
                            default_schemes=self._discovery._default_schemes,
                            port_hint=target.port_hint,
                        )
                        self._emit_if_changed(instances)

        return "continue", latest_rv, event_count

    async def _run_loop(self) -> None:
        resource_version = ""
        slices_by_name: dict[str, Mapping[str, Any]] = {}
        need_list = True

        while not self._stopped:
            try:
                if need_list:
                    resource_version, slices_by_name = await self._list_initial()
                    need_list = False

                action, resource_version, event_count = await self._watch_once(
                    resource_version,
                    slices_by_name,
                )
                if action == "stop" or self._stopped:
                    return
                if action == "relist":
                    need_list = True
                    continue
                if action == "retry":
                    need_list = True
                    await asyncio.sleep(self._discovery._resync_backoff)
                    continue
                # action == "continue": watch stream closed cleanly (e.g. server timeout)
                if event_count == 0:
                    await asyncio.sleep(self._discovery._resync_backoff)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                if self._stopped:
                    return
                _logger.warning(
                    "[kube discovery] watch loop error for %s/%s: %s",
                    self._target.namespace,
                    self._target.service,
                    exc,
                )
                need_list = True
                resource_version = ""
                await asyncio.sleep(self._discovery._resync_backoff)

    async def next(self) -> list[ServiceInstance]:
        if self._stopped:
            raise asyncio.CancelledError("watcher stopped")
        item = await self._queue.get()
        if item is None or self._stopped:
            raise asyncio.CancelledError("watcher stopped")
        return item

    async def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self._discovery._remove_watcher(self)
        self._queue.put_nowait(None)
        if not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass


def _detect_default_api_server() -> str:
    host = os.environ.get("KUBERNETES_SERVICE_HOST", "").strip()
    if not host:
        raise ValueError(
            "Kubernetes API server address not provided and KUBERNETES_SERVICE_HOST is not set. "
            "Pass api_server=... (e.g. 'http://127.0.0.1:8001' with kubectl proxy) when running outside a cluster."
        )
    port = os.environ.get("KUBERNETES_SERVICE_PORT", "443").strip() or "443"
    if ":" in host and not (host.startswith("[") and host.endswith("]")):
        host = f"[{host}]"
    return f"https://{host}:{port}"


def _detect_default_namespace() -> str:
    ns_path = Path(SA_NAMESPACE_PATH)
    try:
        if ns_path.is_file():
            content = ns_path.read_text(encoding="utf-8").strip()
            if content:
                return content
    except OSError:
        pass
    return "default"


class KubeDiscovery:
    """Zero-extra-dependency Kubernetes ``Discovery`` for Kratos HTTP and gRPC clients.

    Directly queries and watches the Kubernetes API Server (``v1/Endpoints`` or
    ``discovery.k8s.io/v1/EndpointSlices``) using ``httpx.AsyncClient``.

    Works out-of-the-box inside a Kubernetes Pod using the mounted ServiceAccount
    token (with automatic projected token reload on every LIST/WATCH request) and
    cluster CA certificate, or outside a cluster via ``api_server`` + ``token``.
    """

    def __init__(
        self,
        *,
        api_server: str | None = None,
        namespace: str | None = None,
        token: str | None = None,
        token_file: str | os.PathLike[str] | None = None,
        ca_cert_path: str | os.PathLike[str] | None = None,
        tls_verify: bool | ssl.SSLContext | None = None,
        resource: ResourceKind = "endpoints",
        default_schemes: Sequence[str] = ("grpc", "http"),
        resync_backoff: float = 1.0,
        request_timeout: float = 10.0,
        watch_timeout_seconds: int | None = None,
        httpx_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if resource not in ("endpoints", "endpointslices"):
            raise ValueError(f"Unsupported Kubernetes discovery resource {resource!r}; expected 'endpoints' or 'endpointslices'")

        self._api_server = (api_server.rstrip("/") if api_server else _detect_default_api_server())
        self._default_namespace = namespace if namespace else _detect_default_namespace()
        self._token = token
        if token is not None:
            self._token_file: Path | None = None
        elif token_file is not None:
            self._token_file = Path(token_file)
        else:
            sa_token = Path(SA_TOKEN_PATH)
            self._token_file = sa_token if sa_token.is_file() else None

        self._resource: ResourceKind = resource
        self._default_schemes: tuple[str, ...] = tuple(default_schemes)
        self._resync_backoff = resync_backoff
        self._request_timeout = request_timeout
        self._watch_timeout_seconds = watch_timeout_seconds

        verify: bool | ssl.SSLContext
        if tls_verify is not None:
            verify = tls_verify
        elif ca_cert_path is not None:
            verify = ssl.create_default_context(cafile=str(ca_cert_path))
        elif self._api_server.startswith("https://") and Path(SA_CA_CERT_PATH).is_file():
            verify = ssl.create_default_context(cafile=SA_CA_CERT_PATH)
        else:
            verify = True

        client_kwargs: dict[str, Any] = {
            "base_url": self._api_server,
            "verify": verify,
            "timeout": httpx.Timeout(request_timeout),
        }
        if httpx_transport is not None:
            client_kwargs["transport"] = httpx_transport

        self._client = httpx.AsyncClient(**client_kwargs)
        self._watchers: set[_KubeWatcher] = set()
        self._closed = False

    @property
    def api_server(self) -> str:
        return self._api_server

    @property
    def default_namespace(self) -> str:
        return self._default_namespace

    @property
    def resource(self) -> ResourceKind:
        return self._resource

    def _read_token(self) -> str:
        if self._token is not None:
            return self._token
        if self._token_file is not None:
            try:
                return self._token_file.read_text(encoding="utf-8").strip()
            except OSError as exc:
                _logger.warning("[kube discovery] failed to read token file %s: %s", self._token_file, exc)
                return ""
        return ""

    def _auth_headers(self) -> dict[str, str]:
        tok = self._read_token()
        if tok:
            return {"Authorization": f"Bearer {tok}"}
        return {}

    async def get_service(self, service_name: str) -> list[ServiceInstance]:
        """Fetch current ready Pod endpoints for ``service_name``."""
        target = parse_kube_target(service_name, default_namespace=self._default_namespace)
        headers = self._auth_headers()

        if self._resource == "endpoints":
            url = f"/api/v1/namespaces/{target.namespace}/endpoints/{target.service}"
            resp = await self._client.get(url, headers=headers)
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            return endpoints_to_instances(
                resp.json(),
                default_schemes=self._default_schemes,
                port_hint=target.port_hint,
            )

        url = f"/apis/discovery.k8s.io/v1/namespaces/{target.namespace}/endpointslices"
        params = {"labelSelector": f"kubernetes.io/service-name={target.service}"}
        resp = await self._client.get(url, params=params, headers=headers)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        data = resp.json()
        items = data.get("items") or []
        return endpointslices_to_instances(
            items,
            service_name=target.service,
            default_schemes=self._default_schemes,
            port_hint=target.port_hint,
        )

    async def watch(self, service_name: str) -> _KubeWatcher:
        """Start watching Kubernetes endpoint changes for ``service_name``."""
        if self._closed:
            raise RuntimeError("KubeDiscovery is already closed")
        watcher = _KubeWatcher(self, service_name)
        self._watchers.add(watcher)
        return watcher

    def _remove_watcher(self, watcher: _KubeWatcher) -> None:
        self._watchers.discard(watcher)

    async def close(self) -> None:
        """Stop all active watchers and close the underlying ``httpx.AsyncClient``."""
        if self._closed:
            return
        self._closed = True
        for watcher in list(self._watchers):
            await watcher.stop()
        await self._client.aclose()

    async def __aenter__(self) -> KubeDiscovery:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()


KubeResolverDiscovery = KubeDiscovery

__all__ = [
    "SA_TOKEN_PATH",
    "SA_CA_CERT_PATH",
    "SA_NAMESPACE_PATH",
    "ResourceKind",
    "KubeTarget",
    "parse_kube_target",
    "endpoints_to_instances",
    "endpointslices_to_instances",
    "KubeDiscovery",
    "KubeResolverDiscovery",
]
