"""Nginx Smooth Weighted Round-Robin balancer matching go-kratos/selector/wrr."""

from __future__ import annotations

from kratos.selector.base import (
    ERR_NO_AVAILABLE,
    Balancer,
    Builder,
    DefaultBuilder,
    DoneFunc,
    Selector,
    WeightedNode,
)
from kratos.selector.node.direct import DirectNodeBuilder

NAME = "wrr"


def _equal_nodes(a: list[WeightedNode], b: list[WeightedNode]) -> bool:
    if len(a) != len(b):
        return False
    a_addrs = {n.address for n in a}
    return all(n.address in a_addrs for n in b)


class WRRBalancer:
    """Nginx smooth weighted round-robin load balancer."""

    def __init__(self) -> None:
        self._current_weight: dict[str, float] = {}
        self._last_nodes: list[WeightedNode] = []

    def pick(self, nodes: list[WeightedNode]) -> tuple[WeightedNode, DoneFunc]:
        if not nodes:
            raise ERR_NO_AVAILABLE

        if not _equal_nodes(self._last_nodes, nodes):
            self._last_nodes = list(nodes)
            current_addrs = {n.address for n in nodes}
            for addr in list(self._current_weight.keys()):
                if addr not in current_addrs:
                    del self._current_weight[addr]

        total_weight = 0.0
        selected: WeightedNode | None = None
        select_weight = 0.0

        for node in nodes:
            w = node.weight()
            total_weight += w
            cwt = self._current_weight.get(node.address, 0.0) + w
            self._current_weight[node.address] = cwt
            if selected is None or select_weight < cwt:
                select_weight = cwt
                selected = node

        assert selected is not None
        self._current_weight[selected.address] = select_weight - total_weight
        return selected, selected.pick()


class WRRBalancerBuilder:
    def build(self) -> Balancer:
        return WRRBalancer()


def new_builder() -> Builder:
    return DefaultBuilder(node=DirectNodeBuilder(), balancer=WRRBalancerBuilder())


def new() -> Selector:
    return new_builder().build()


__all__ = ["NAME", "WRRBalancer", "WRRBalancerBuilder", "new_builder", "new"]
