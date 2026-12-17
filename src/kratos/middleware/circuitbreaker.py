"""Google SRE adaptive circuit breaker middleware matching go-kratos."""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from kratos import errors, transport
from kratos.middleware.base import Handler, Middleware

ERR_NOT_ALLOWED = errors.new(
    503,
    "CIRCUITBREAKER",
    "request failed due to circuit breaker triggered",
)

STATE_OPEN = 0
STATE_CLOSED = 1


@runtime_checkable
class CircuitBreaker(Protocol):
    def allow(self) -> bool: ...

    def mark_success(self) -> None: ...

    def mark_failed(self) -> None: ...


@dataclass
class _CounterBucket:
    slot: int = 0
    success: int = 0
    total: int = 0


class _RollingCounter:
    def __init__(self, size: int, bucket_duration_ns: int) -> None:
        self._buckets = [_CounterBucket() for _ in range(size)]
        self._bucket_duration_ns = max(1, bucket_duration_ns)

    def _current_slot(self) -> int:
        return time.monotonic_ns() // self._bucket_duration_ns

    def add(self, success: int) -> None:
        slot = self._current_slot()
        bucket = self._buckets[slot % len(self._buckets)]
        if bucket.slot != slot:
            bucket.slot = slot
            bucket.success = 0
            bucket.total = 0
        bucket.success += success
        bucket.total += 1

    def summary(self) -> tuple[int, int]:
        slot = self._current_slot()
        size = len(self._buckets)
        total_success = 0
        total_count = 0
        for bucket in self._buckets:
            if bucket.total == 0 or (slot - bucket.slot) >= size or bucket.slot > slot:
                continue
            total_success += bucket.success
            total_count += bucket.total
        return total_success, total_count


class SREBreaker:
    """SRE adaptive circuit breaker matching go-kratos/internal/circuitbreaker/sre.go."""

    def __init__(
        self,
        *,
        failure_ratio: float = 0.5,
        request: int = 20,
        bucket: int = 10,
        window: float = 3.0,
        rng: Callable[[], float] | None = None,
    ) -> None:
        if failure_ratio < 0.0 or failure_ratio >= 1.0:
            failure_ratio = 0.5
        if request < 1:
            request = 1
        if bucket < 1:
            bucket = 1
        if window <= 0:
            window = 3.0

        window_ns = int(window * 1_000_000_000)
        bucket_duration_ns = max(1, window_ns // bucket)
        self._stat = _RollingCounter(bucket, bucket_duration_ns)
        self._k = 1.0 / (1.0 - failure_ratio)
        self._request = request
        self._rng = rng if rng is not None else random.random
        self.state = STATE_CLOSED

    def allow(self) -> bool:
        successes, total = self._stat.summary()
        requests = self._k * float(successes)
        if total < self._request or float(total) < requests:
            self.state = STATE_CLOSED
            return True
        self.state = STATE_OPEN
        drop_ratio = max(0.0, (float(total) - requests) / float(total + 1))
        if self._rng() < drop_ratio:
            return False
        return True

    def mark_success(self) -> None:
        self._stat.add(1)

    def mark_failed(self) -> None:
        self._stat.add(0)


def client(
    *,
    breaker_factory: Callable[[], CircuitBreaker] | None = None,
) -> Middleware:
    """Client circuit-breaker middleware maintaining one breaker per operation."""
    factory = breaker_factory if breaker_factory is not None else SREBreaker
    group: dict[str, CircuitBreaker] = {}

    def _get_breaker(operation: str) -> CircuitBreaker:
        b = group.get(operation)
        if b is None:
            b = factory()
            group[operation] = b
        return b

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_client_context()
            op = tr.operation if tr is not None else ""
            breaker = _get_breaker(op)
            if not breaker.allow():
                breaker.mark_failed()
                raise ERR_NOT_ALLOWED
            try:
                reply = await handler(req)
            except BaseException as exc:
                if (
                    errors.is_internal_server(exc)
                    or errors.is_service_unavailable(exc)
                    or errors.is_gateway_timeout(exc)
                ):
                    breaker.mark_failed()
                else:
                    breaker.mark_success()
                raise
            breaker.mark_success()
            return reply

        return _inner

    return _mw


__all__ = [
    "ERR_NOT_ALLOWED",
    "STATE_OPEN",
    "STATE_CLOSED",
    "CircuitBreaker",
    "SREBreaker",
    "client",
]
