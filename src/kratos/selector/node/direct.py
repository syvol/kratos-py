"""Direct weighted node matching go-kratos/selector/node/direct."""

from __future__ import annotations

import time

from kratos.selector.base import DoneFunc, DoneInfo, Node, WeightedNode

DEFAULT_WEIGHT = 100.0


class DirectNode:
    """WeightedNode delegating directly to the node's initial weight (or 100.0)."""

    def __init__(self, node: Node) -> None:
        self._node = node
        self._last_pick_ns: int = 0

    @property
    def scheme(self) -> str:
        return self._node.scheme

    @property
    def address(self) -> str:
        return self._node.address

    @property
    def service_name(self) -> str:
        return self._node.service_name

    @property
    def initial_weight(self) -> int | None:
        return self._node.initial_weight

    @property
    def version(self) -> str:
        return self._node.version

    @property
    def metadata(self) -> dict[str, str]:
        return self._node.metadata

    def raw(self) -> Node:
        return self._node

    def weight(self) -> float:
        w = self._node.initial_weight
        if w is not None:
            return float(w)
        return DEFAULT_WEIGHT

    def pick(self) -> DoneFunc:
        self._last_pick_ns = time.monotonic_ns()
        return _noop_done

    def pick_elapsed_ns(self) -> int:
        return time.monotonic_ns() - self._last_pick_ns


def _noop_done(_di: DoneInfo) -> None:
    return None


class DirectNodeBuilder:
    def build(self, node: Node) -> WeightedNode:
        return DirectNode(node)


__all__ = ["DEFAULT_WEIGHT", "DirectNode", "DirectNodeBuilder"]
