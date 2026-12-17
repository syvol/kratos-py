"""Request metadata storage and contextvars propagation compatible with go-kratos."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar


class Metadata:
    """Case-insensitive multi-value metadata map."""

    def __init__(
        self,
        *mds: Metadata | Mapping[str, str | Sequence[str]] | None,
        **kwargs: str | Sequence[str],
    ) -> None:
        self._data: dict[str, list[str]] = {}
        for m in mds:
            if m is None:
                continue
            if isinstance(m, Metadata):
                for k, v_list in m.items():
                    for v in v_list:
                        self.add(k, v)
            else:
                for k, v_or_list in m.items():
                    if isinstance(v_or_list, str):
                        self.add(k, v_or_list)
                    else:
                        for v in v_or_list:
                            self.add(k, v)
        for k, v_or_list in kwargs.items():
            if isinstance(v_or_list, str):
                self.add(k, v_or_list)
            else:
                for v in v_or_list:
                    self.add(k, v)

    def add(self, key: str, value: str) -> None:
        if not key:
            return
        lower_key = key.lower()
        self._data.setdefault(lower_key, []).append(value)

    def get(self, key: str) -> str:
        vals = self._data.get(key.lower())
        if not vals:
            return ""
        return vals[0]

    def set(self, key: str, value: str) -> None:
        if not key or not value:
            return
        self._data[key.lower()] = [value]

    def values(self, key: str) -> list[str]:
        vals = self._data.get(key.lower())
        return list(vals) if vals else []

    def keys(self) -> list[str]:
        return list(self._data.keys())

    def items(self) -> Iterator[tuple[str, list[str]]]:
        for k, v in self._data.items():
            yield k, list(v)

    def range(self, fn: Callable[[str, list[str]], bool]) -> None:
        for k, v in self._data.items():
            if not fn(k, list(v)):
                break

    def clone(self) -> Metadata:
        md = Metadata()
        for k, v in self._data.items():
            md._data[k] = list(v)
        return md

    def __contains__(self, key: object) -> bool:
        if not isinstance(key, str):
            return False
        return key.lower() in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Metadata):
            return False
        return self._data == other._data

    def __repr__(self) -> str:
        return f"Metadata({self._data!r})"


_server_md_var: ContextVar[Metadata | None] = ContextVar("kratos_server_metadata", default=None)
_client_md_var: ContextVar[Metadata | None] = ContextVar("kratos_client_metadata", default=None)


def from_server_context() -> Metadata | None:
    """Return the server metadata stored in the current async context, if any."""
    return _server_md_var.get()


def from_client_context() -> Metadata | None:
    """Return the client metadata stored in the current async context, if any."""
    return _client_md_var.get()


def _coerce_metadata(md: Metadata | Mapping[str, str | Sequence[str]] | None) -> Metadata:
    if md is None:
        return Metadata()
    if isinstance(md, Metadata):
        return md.clone()
    return Metadata(md)


@contextmanager
def server_context(md: Metadata | Mapping[str, str | Sequence[str]]) -> Iterator[Metadata]:
    """Bind server metadata to the current context for the duration of the with-block."""
    coerced = _coerce_metadata(md)
    token = _server_md_var.set(coerced)
    try:
        yield coerced
    finally:
        _server_md_var.reset(token)


@contextmanager
def client_context(md: Metadata | Mapping[str, str | Sequence[str]]) -> Iterator[Metadata]:
    """Bind client metadata to the current context for the duration of the with-block."""
    coerced = _coerce_metadata(md)
    token = _client_md_var.set(coerced)
    try:
        yield coerced
    finally:
        _client_md_var.reset(token)


@contextmanager
def append_to_client_context(*kv: str, **kwargs: str) -> Iterator[Metadata]:
    """Merge key/value pairs into the current client metadata context."""
    if len(kv) % 2 == 1:
        raise ValueError(
            f"metadata: append_to_client_context got an odd number of input pairs: {len(kv)}"
        )
    existing = from_client_context()
    md = existing.clone() if existing is not None else Metadata()
    for i in range(0, len(kv), 2):
        md.set(kv[i], kv[i + 1])
    for k, v in kwargs.items():
        md.set(k, v)
    token = _client_md_var.set(md)
    try:
        yield md
    finally:
        _client_md_var.reset(token)


@contextmanager
def merge_to_client_context(
    cmd: Metadata | Mapping[str, str | Sequence[str]],
) -> Iterator[Metadata]:
    """Merge another Metadata or mapping into the current client metadata context."""
    existing = from_client_context()
    md = existing.clone() if existing is not None else Metadata()
    incoming = _coerce_metadata(cmd)
    for k, vals in incoming.items():
        md._data[k] = list(vals)
    token = _client_md_var.set(md)
    try:
        yield md
    finally:
        _client_md_var.reset(token)


__all__ = [
    "Metadata",
    "from_server_context",
    "from_client_context",
    "server_context",
    "client_context",
    "append_to_client_context",
    "merge_to_client_context",
]
