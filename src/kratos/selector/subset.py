"""Consistent-hashing subsetting matching go-kratos/internal/subset/subset.go."""

from __future__ import annotations

import bisect
from collections.abc import Sequence
from typing import TypeVar

T = TypeVar("T")

_FNV_OFFSET_BASIS = 0x811C9DC5
_FNV_PRIME = 0x01000193
_VIRTUAL_REPLICAS = 160


def fnv1a_32(key: str) -> int:
    """Compute FNV-1a 32-bit hash matching Go's hash/fnv.New32a()."""
    h = _FNV_OFFSET_BASIS
    for b in key.encode("utf-8"):
        h ^= b
        h = (h * _FNV_PRIME) & 0xFFFFFFFF
    return h


def subset(select_key: str, instances: Sequence[T], num: int) -> list[T]:
    """Return a deterministic subset of up to num instances for select_key."""
    if num <= 0 or len(instances) <= num:
        return list(instances)

    circle: dict[int, T] = {}
    seen_members: set[str] = set()
    for ins in instances:
        key = str(ins)
        if key in seen_members:
            continue
        seen_members.add(key)
        for i in range(_VIRTUAL_REPLICAS):
            circle[fnv1a_32(f"{i}{key}")] = ins

    if not circle:
        return list(instances)

    target_count = min(num, len(seen_members))
    sorted_hashes = sorted(circle.keys())
    ring_len = len(sorted_hashes)

    offset = bisect.bisect_right(sorted_hashes, fnv1a_32(select_key))
    if offset >= ring_len:
        offset = 0

    out: list[T] = []
    out_keys: set[str] = set()
    idx = offset
    while True:
        ins = circle[sorted_hashes[idx]]
        ins_key = str(ins)
        if ins_key not in out_keys:
            out_keys.add(ins_key)
            out.append(ins)
            if len(out) == target_count:
                return out
        idx = (idx + 1) % ring_len
        if idx == offset:
            break
    return out


__all__ = ["fnv1a_32", "subset"]
