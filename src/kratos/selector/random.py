"""Random balancer matching go-kratos/selector/random."""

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
from kratos.selector.node.direct import DirectNodeBuilder

NAME = "random"


class RandomBalancer:
    """Uniform random node picker."""

    def __init__(self, *, rng: random.Random | None = None) -> None:
        self._rng = rng if rng is not None else random.Random()

    def pick(self, nodes: list[WeightedNode]) -> tuple[WeightedNode, DoneFunc]:
        if not nodes:
            raise ERR_NO_AVAILABLE
        selected = nodes[self._rng.randrange(len(nodes))]
        return selected, selected.pick()


class RandomBalancerBuilder:
    def build(self) -> Balancer:
        return RandomBalancer()


def new_builder() -> Builder:
    return DefaultBuilder(node=DirectNodeBuilder(), balancer=RandomBalancerBuilder())


def new() -> Selector:
    return new_builder().build()


__all__ = ["NAME", "RandomBalancer", "RandomBalancerBuilder", "new_builder", "new"]
