"""Core selector abstractions, DefaultSelector, Peer context, and endpoint helpers."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable
from urllib.parse import urlparse

from kratos import errors
from kratos.registry.base import ServiceInstance

ERR_NO_AVAILABLE = errors.service_unavailable("no_available_node", "")


@runtime_checkable
class ReplyMD(Protocol):
    def get(self, key: str) -> str: ...


@dataclass
class DoneInfo:
    """Callback payload reported when an RPC completes."""

    err: BaseException | None = None
    reply_md: ReplyMD | None = None
    bytes_sent: bool = False
    bytes_received: bool = False


DoneFunc = Callable[[DoneInfo], None]


@runtime_checkable
class Node(Protocol):
    """Service node metadata for load balancing."""

    @property
    def scheme(self) -> str: ...

    @property
    def address(self) -> str: ...

    @property
    def service_name(self) -> str: ...

    @property
    def initial_weight(self) -> int | None: ...

    @property
    def version(self) -> str: ...

    @property
    def metadata(self) -> dict[str, str]: ...


@runtime_checkable
class WeightedNode(Node, Protocol):
    """Node carrying live scheduling weight and pick callback."""

    def raw(self) -> Node: ...

    def weight(self) -> float: ...

    def pick(self) -> DoneFunc: ...

    def pick_elapsed_ns(self) -> int: ...


@runtime_checkable
class WeightedNodeBuilder(Protocol):
    def build(self, node: Node) -> WeightedNode: ...


NodeFilter = Callable[[list[Node]], list[Node]]


@runtime_checkable
class Balancer(Protocol):
    def pick(self, nodes: list[WeightedNode]) -> tuple[WeightedNode, DoneFunc]: ...


@runtime_checkable
class BalancerBuilder(Protocol):
    def build(self) -> Balancer: ...


@runtime_checkable
class Rebalancer(Protocol):
    def apply(self, nodes: Sequence[Node]) -> None: ...


@runtime_checkable
class Selector(Rebalancer, Protocol):
    def select(self, *, node_filters: Sequence[NodeFilter] = ()) -> tuple[Node, DoneFunc]: ...


@runtime_checkable
class Builder(Protocol):
    def build(self) -> Selector: ...


class DefaultNode:
    """Default Node implementation built from a ServiceInstance."""

    def __init__(
        self,
        scheme: str,
        address: str,
        *,
        weight: int | None = None,
        version: str = "",
        service_name: str = "",
        metadata: dict[str, str] | None = None,
    ) -> None:
        self._scheme = scheme
        self._address = address
        self._weight = weight
        self._version = version
        self._service_name = service_name
        self._metadata = dict(metadata) if metadata else {}

    @property
    def scheme(self) -> str:
        return self._scheme

    @property
    def address(self) -> str:
        return self._address

    @property
    def service_name(self) -> str:
        return self._service_name

    @property
    def initial_weight(self) -> int | None:
        return self._weight

    @property
    def version(self) -> str:
        return self._version

    @property
    def metadata(self) -> dict[str, str]:
        return self._metadata

    def __repr__(self) -> str:
        return f"DefaultNode(scheme={self._scheme!r}, address={self._address!r}, version={self._version!r})"


def new_node(scheme: str, addr: str, instance: ServiceInstance | None = None) -> DefaultNode:
    """Create a DefaultNode from a ServiceInstance, extracting metadata['weight'] if valid."""
    weight: int | None = None
    version = ""
    name = ""
    md: dict[str, str] = {}
    if instance is not None:
        name = instance.name
        version = instance.version
        md = dict(instance.metadata)
        raw_weight = instance.metadata.get("weight")
        if raw_weight is not None:
            try:
                weight = int(raw_weight)
            except ValueError:
                weight = None
    return DefaultNode(
        scheme=scheme,
        address=addr,
        weight=weight,
        version=version,
        service_name=name,
        metadata=md,
    )


@dataclass
class Peer:
    """Peer information populated during node selection."""

    node: Node | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


_peer_var: ContextVar[Peer | None] = ContextVar("kratos_selector_peer", default=None)


def from_peer_context() -> Peer | None:
    """Return the Peer bound to the current async context, if any."""
    return _peer_var.get()


@contextmanager
def peer_context(peer: Peer | None = None) -> Iterator[Peer]:
    """Bind a Peer object to the current async context."""
    p = peer if peer is not None else Peer()
    token = _peer_var.set(p)
    try:
        yield p
    finally:
        _peer_var.reset(token)


def endpoint_scheme(scheme: str, is_secure: bool) -> str:
    return f"{scheme}s" if is_secure else scheme


def parse_endpoint(endpoints: Sequence[str], scheme: str, *, is_secure: bool = False) -> str:
    """Return host:port for the first endpoint matching scheme (or scheme+'s' if secure)."""
    target_scheme = endpoint_scheme(scheme, is_secure)
    for ep in endpoints:
        parsed = urlparse(ep)
        if parsed.scheme == target_scheme:
            return parsed.netloc
    return ""


class DefaultSelector:
    """Composite Selector combining WeightedNodeBuilder, NodeFilters, and Balancer."""

    def __init__(self, node_builder: WeightedNodeBuilder, balancer: Balancer) -> None:
        self._node_builder = node_builder
        self._balancer = balancer
        self._nodes: list[WeightedNode] = []

    def apply(self, nodes: Sequence[Node]) -> None:
        self._nodes = [self._node_builder.build(n) for n in nodes]

    def select(self, *, node_filters: Sequence[NodeFilter] = ()) -> tuple[Node, DoneFunc]:
        nodes = self._nodes
        if not nodes:
            raise ERR_NO_AVAILABLE

        if node_filters:
            filtered: list[Node] = list(nodes)
            for fn in node_filters:
                filtered = fn(filtered)
            candidates: list[WeightedNode] = [n for n in filtered]  # type: ignore[misc]
        else:
            candidates = nodes

        if not candidates:
            raise ERR_NO_AVAILABLE

        wn, done = self._balancer.pick(candidates)
        peer = from_peer_context()
        if peer is not None:
            peer.node = wn.raw()
        return wn.raw(), done


class DefaultBuilder:
    """Builder assembling a DefaultSelector from WeightedNodeBuilder + BalancerBuilder."""

    def __init__(self, node: WeightedNodeBuilder, balancer: BalancerBuilder) -> None:
        self._node = node
        self._balancer = balancer

    def build(self) -> Selector:
        return DefaultSelector(
            node_builder=self._node,
            balancer=self._balancer.build(),
        )


_global_selector_builder: Builder | None = None


def set_global_selector(builder: Builder) -> None:
    """Set the global default selector Builder."""
    global _global_selector_builder
    _global_selector_builder = builder


def global_selector() -> Builder:
    """Return the global default selector Builder (defaults to WRR)."""
    global _global_selector_builder
    if _global_selector_builder is None:
        from kratos.selector import wrr

        _global_selector_builder = wrr.new_builder()
    return _global_selector_builder


__all__ = [
    "ERR_NO_AVAILABLE",
    "ReplyMD",
    "DoneInfo",
    "DoneFunc",
    "Node",
    "WeightedNode",
    "WeightedNodeBuilder",
    "NodeFilter",
    "Balancer",
    "BalancerBuilder",
    "Rebalancer",
    "Selector",
    "Builder",
    "DefaultNode",
    "new_node",
    "Peer",
    "from_peer_context",
    "peer_context",
    "endpoint_scheme",
    "parse_endpoint",
    "DefaultSelector",
    "DefaultBuilder",
    "set_global_selector",
    "global_selector",
]
