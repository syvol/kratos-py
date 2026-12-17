"""Power-of-Two-Choices (P2C) balancer matching go-kratos/selector/p2c."""

from __future__ import annotations

import random

from kratos.selector.base import (
    ERR_NO_AVAILABLE,
    Balancer,
    Builder,
    DefaultBuilder,
    DoneFunc,
    Selector,
    WeightedNode,
)
from kratos.selector.node.ewma import ErrHandler, EWMANodeBuilder

NAME = "p2c"
FORCE_PICK_NS = 3_000_000_000  # 3 seconds


class P2CBalancer:
    """Power-of-Two-Choices balancer with periodic forced probing of cold nodes."""

    def __init__(self, *, rng: random.Random | None = None) -> None:
        self._rng = rng if rng is not None else random.Random()
        self._forcing = False

    def _pre_pick(self, nodes: list[WeightedNode]) -> tuple[WeightedNode, WeightedNode]:
        a = self._rng.randrange(len(nodes))
        b = self._rng.randrange(len(nodes) - 1)
        if b >= a:
            b += 1
        return nodes[a], nodes[b]

    def pick(self, nodes: list[WeightedNode]) -> tuple[WeightedNode, DoneFunc]:
        if not nodes:
            raise ERR_NO_AVAILABLE
        if len(nodes) == 1:
            return nodes[0], nodes[0].pick()

        node_a, node_b = self._pre_pick(nodes)
        if node_b.weight() > node_a.weight():
            pc, upc = node_b, node_a
        else:
            pc, upc = node_a, node_b

        if upc.pick_elapsed_ns() > FORCE_PICK_NS and not self._forcing:
            self._forcing = True
            try:
                pc = upc
                return pc, pc.pick()
            finally:
                self._forcing = False

        return pc, pc.pick()


class P2CBalancerBuilder:
    def build(self) -> Balancer:
        return P2CBalancer()


def new_builder(*, err_handler: ErrHandler | None = None) -> Builder:
    return DefaultBuilder(
        node=EWMANodeBuilder(err_handler=err_handler),
        balancer=P2CBalancerBuilder(),
    )


def new(*, err_handler: ErrHandler | None = None) -> Selector:
    return new_builder(err_handler=err_handler).build()


__all__ = ["NAME", "FORCE_PICK_NS", "P2CBalancer", "P2CBalancerBuilder", "new_builder", "new"]
