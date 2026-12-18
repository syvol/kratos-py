"""Server rate-limiting middleware matching go-kratos/middleware/ratelimit."""

from __future__ import annotations

import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from kratos import errors
from kratos.middleware.base import Handler, Middleware

ERR_LIMIT_EXCEED = errors.new(
    429,
    "RATELIMIT",
    "service unavailable due to rate limit exceeded",
)


@dataclass
class DoneInfo:
    err: BaseException | None = None


DoneFunc = Callable[[DoneInfo], None]


@runtime_checkable
class Limiter(Protocol):
    """Rate limiter interface. Returns DoneFunc if allowed, or None if rejected."""

    def allow(self) -> DoneFunc | None: ...


class TokenBucketLimiter:
    """Simple monotonic token-bucket rate limiter."""

    def __init__(self, *, rate: float, capacity: int) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self._rate = float(rate)
        self._capacity = float(capacity)
        self._tokens = float(capacity)
        self._last_refill = time.monotonic()

    def allow(self) -> DoneFunc | None:
        now = time.monotonic()
        elapsed = max(0.0, now - self._last_refill)
        self._last_refill = now
        self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
        if self._tokens < 1.0:
            return None
        self._tokens -= 1.0
        return _noop_done


@dataclass
class _Bucket:
    slot: int = 0
    count: int = 0
    total_rt_ns: int = 0


class BBRLimiter:
    """Adaptive BBR concurrency limiter inspired by go-kratos/internal/ratelimit/bbr.go."""

    def __init__(
        self,
        *,
        window: float = 1.0,
        bucket: int = 10,
        cpu_threshold: int = 800,
        cpu_getter: Callable[[], int] | None = None,
    ) -> None:
        self._window = max(0.1, window)
        self._bucket_count = max(1, bucket)
        self._bucket_ns = max(1, int((self._window * 1_000_000_000) // self._bucket_count))
        self._cpu_threshold = cpu_threshold
        self._cpu_getter = cpu_getter if cpu_getter is not None else _default_cpu_usage
        self._buckets = [_Bucket() for _ in range(self._bucket_count)]
        self._in_flight = 0
        self._drop_until_ns = 0

    def _current_slot(self) -> int:
        return time.monotonic_ns() // self._bucket_ns

    def _record_pass(self, rt_ns: int) -> None:
        slot = self._current_slot()
        b = self._buckets[slot % self._bucket_count]
        if b.slot != slot:
            b.slot = slot
            b.count = 0
            b.total_rt_ns = 0
        b.count += 1
        b.total_rt_ns += max(1, rt_ns)

    def _max_pass_and_min_rt_ms(self) -> tuple[int, float]:
        slot = self._current_slot()
        max_pass = 1
        min_rt_ms = float("inf")
        for b in self._buckets:
            if b.count == 0 or (slot - b.slot) >= self._bucket_count or b.slot > slot:
                continue
            if b.count > max_pass:
                max_pass = b.count
            avg_rt_ms = (b.total_rt_ns / b.count) / 1_000_000.0
            if avg_rt_ms < min_rt_ms:
                min_rt_ms = avg_rt_ms
        if math.isinf(min_rt_ms):
            min_rt_ms = 1.0
        return max_pass, max(0.1, min_rt_ms)

    def _max_flight(self) -> int:
        max_pass, min_rt_ms = self._max_pass_and_min_rt_ms()
        buckets_per_sec = self._bucket_count / self._window
        return max(1, math.floor(max_pass * min_rt_ms * (buckets_per_sec / 1000.0) + 0.5))

    def allow(self) -> DoneFunc | None:
        now = time.monotonic_ns()
        if self._cpu_getter() >= self._cpu_threshold or now < self._drop_until_ns:
            if self._in_flight > self._max_flight():
                self._drop_until_ns = now + 1_000_000_000
                return None

        self._in_flight += 1
        start = now
        finished = False

        def _done(di: DoneInfo) -> None:
            nonlocal finished
            if finished:
                return
            finished = True
            self._in_flight = max(0, self._in_flight - 1)
            if di.err is None:
                self._record_pass(time.monotonic_ns() - start)

        return _done


def _noop_done(_di: DoneInfo) -> None:
    return None


def _default_cpu_usage() -> int:
    # Conservative default (0..1000) when no external CPU sampler is wired
    return 0


def server(*, limiter: Limiter | None = None) -> Middleware:
    """Server rate-limiting middleware."""
    lim: Limiter = limiter if limiter is not None else BBRLimiter()

    def _mw(handler: Handler) -> Handler:
        async def _inner(req: Any) -> Any:
            done = lim.allow()
            if done is None:
                raise ERR_LIMIT_EXCEED
            err: BaseException | None = None
            try:
                return await handler(req)
            except BaseException as exc:
                err = exc
                raise
            finally:
                done(DoneInfo(err=err))

        return _inner

    return _mw


__all__ = [
    "ERR_LIMIT_EXCEED",
    "DoneInfo",
    "DoneFunc",
    "Limiter",
    "TokenBucketLimiter",
    "BBRLimiter",
    "server",
]
