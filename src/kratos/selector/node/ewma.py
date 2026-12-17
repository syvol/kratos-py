"""EWMA weighted node matching go-kratos/selector/node/ewma/node.go."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Callable

import httpx

from kratos import errors
from kratos.selector.base import DoneFunc, DoneInfo, Node, WeightedNode

# Mean lifetime of `cost` (600ms in nanoseconds)
_TAU_NS = 600_000_000
# Penalty lag when no statistics are collected yet (100us in nanoseconds)
_PENALTY_NS = 100_000
_ZONE_OFFSET_NS = 5_000_000
_WEIGHT_CACHE_TTL_NS = 5_000_000
_INFLIGHT_SLOTS = 200

ErrHandler = Callable[[BaseException], bool]


def _is_penalized_error(err: BaseException, err_handler: ErrHandler | None) -> bool:
    if err_handler is not None and err_handler(err):
        return True
    if isinstance(
        err,
        (
            TimeoutError,
            asyncio.TimeoutError,
            asyncio.CancelledError,
            httpx.TransportError,
            OSError,
        ),
    ):
        return True
    if errors.is_service_unavailable(err) or errors.is_gateway_timeout(err):
        return True
    return False


class EWMANode:
    """WeightedNode tracking EWMA latency, inflight load, and health score."""

    def __init__(self, node: Node, err_handler: ErrHandler | None = None) -> None:
        self._node = node
        self._err_handler = err_handler
        self._lag: int = 0
        self._success: int = 1000
        self._inflight: int = 1
        self._inflights: list[int] = [0] * _INFLIGHT_SLOTS
        self._stamp: int = 0
        self._reqs: int = 0
        self._last_pick_ns: int = 0
        self._cached_weight: float | None = None
        self._cached_at_ns: int = 0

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

    def _predict(self, avg_lag: int, now: int) -> int:
        total = 0
        slow_num = 0
        total_num = 0
        for start in self._inflights:
            if start != 0:
                total_num += 1
                lag = now - start
                if lag > avg_lag:
                    slow_num += 1
                    total += lag
        if total_num > 0 and slow_num >= (total_num // 2 + 1):
            return total // slow_num
        return 0

    def _load(self, now: int) -> int:
        avg_lag = self._lag
        predict = self._predict(avg_lag, now)
        if avg_lag == 0:
            return _PENALTY_NS * max(1, self._inflight)
        if predict > avg_lag:
            avg_lag = predict
        avg_lag += _ZONE_OFFSET_NS
        avg_lag = int(math.sqrt(float(avg_lag)))
        return max(1, avg_lag) * max(1, self._inflight)

    def pick(self) -> DoneFunc:
        start = time.monotonic_ns()
        self._last_pick_ns = start
        self._inflight += 1
        self._reqs += 1
        slot = self._reqs % _INFLIGHT_SLOTS
        swapped = False
        if self._inflights[slot] == 0:
            self._inflights[slot] = start
            swapped = True

        finished = False

        def done(di: DoneInfo) -> None:
            nonlocal finished
            if finished:
                return
            finished = True

            if swapped and self._inflights[slot] == start:
                self._inflights[slot] = 0
            self._inflight = max(1, self._inflight - 1)

            now = time.monotonic_ns()
            prev_stamp = self._stamp
            self._stamp = now
            td = max(0, now - prev_stamp)
            w = math.exp(-float(td) / float(_TAU_NS))

            lag = max(1, now - start)
            old_lag = self._lag
            if old_lag == 0:
                w = 0.0
            self._lag = int(float(old_lag) * w + float(lag) * (1.0 - w))

            success = 1000
            if di.err is not None and _is_penalized_error(di.err, self._err_handler):
                success = 0
            self._success = int(float(self._success) * w + float(success) * (1.0 - w))

        return done

    def weight(self) -> float:
        now = time.monotonic_ns()
        if self._cached_weight is None or (now - self._cached_at_ns) > _WEIGHT_CACHE_TTL_NS:
            health = self._success
            load = self._load(now)
            w = float(health * 10_000) / float(max(1, load))
            self._cached_weight = w
            self._cached_at_ns = now
            return w
        return self._cached_weight

    def pick_elapsed_ns(self) -> int:
        return time.monotonic_ns() - self._last_pick_ns


class EWMANodeBuilder:
    def __init__(self, err_handler: ErrHandler | None = None) -> None:
        self.err_handler = err_handler

    def build(self, node: Node) -> WeightedNode:
        return EWMANode(node, err_handler=self.err_handler)


__all__ = ["ErrHandler", "EWMANode", "EWMANodeBuilder"]
