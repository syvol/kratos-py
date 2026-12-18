"""Core transport abstractions (Kind, Header, Transporter, contextvars)."""

from __future__ import annotations

import socket
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from enum import StrEnum
from typing import Protocol, runtime_checkable


@runtime_checkable
class Server(Protocol):
    """Transport server interface matching go-kratos/transport.Server."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...


@runtime_checkable
class Endpointer(Protocol):
    """Registry endpoint provider matching go-kratos/transport.Endpointer."""

    def endpoint(self) -> str: ...


def parse_host_port(address: str) -> tuple[str, int]:
    """Parse '[host]:port' or 'host:port' or ':port' into (bind_host, port)."""
    raw = address.strip()
    if not raw:
        return "0.0.0.0", 0
    if raw.startswith("["):
        end_bracket = raw.find("]")
        if end_bracket == -1:
            raise ValueError(f"invalid IPv6 address: {address!r}")
        host = raw[1:end_bracket]
        rest = raw[end_bracket + 1 :]
        if not rest.startswith(":"):
            raise ValueError(f"missing port in address: {address!r}")
        return host or "::", int(rest[1:])
    if ":" not in raw:
        raise ValueError(f"missing port in address: {address!r}")
    host, port_str = raw.rsplit(":", 1)
    return host or "0.0.0.0", int(port_str)


def _detect_local_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            if ip:
                return str(ip)
    except OSError:
        pass
    return "127.0.0.1"


def extract_host_port(address: str, actual_port: int) -> str:
    """Resolve an advertizable host:port from bind address and actual bound port."""
    host, _ = parse_host_port(address)
    if host in ("", "0.0.0.0", "::"):
        host = _detect_local_ip()
    if ":" in host and not host.startswith("["):
        return f"[{host}]:{actual_port}"
    return f"{host}:{actual_port}"


class Kind(StrEnum):
    """Transport protocol kind."""

    GRPC = "grpc"
    HTTP = "http"


class Header:
    """Case-insensitive multi-value transport header carrier."""

    def __init__(
        self,
        initial: Header | Mapping[str, str | Sequence[str]] | Iterable[tuple[str, str]] | None = None,
    ) -> None:
        # Maps lower_key -> (canonical_key, list[str])
        self._store: dict[str, tuple[str, list[str]]] = {}
        if initial is not None:
            if isinstance(initial, Header):
                for k, vals in initial.items():
                    for v in vals:
                        self.add(k, v)
            elif isinstance(initial, Mapping):
                for k, v_or_list in initial.items():
                    if isinstance(v_or_list, str):
                        self.add(k, v_or_list)
                    else:
                        for v in v_or_list:
                            self.add(k, v)
            else:
                for k, v in initial:
                    self.add(k, v)

    def get(self, key: str) -> str:
        entry = self._store.get(key.lower())
        if not entry or not entry[1]:
            return ""
        return entry[1][0]

    def set(self, key: str, value: str) -> None:
        if not key:
            return
        self._store[key.lower()] = (key, [value])

    def add(self, key: str, value: str) -> None:
        if not key:
            return
        lk = key.lower()
        if lk in self._store:
            self._store[lk][1].append(value)
        else:
            self._store[lk] = (key, [value])

    def delete(self, key: str) -> None:
        self._store.pop(key.lower(), None)

    def keys(self) -> list[str]:
        return [orig_k for orig_k, _ in self._store.values()]

    def values(self, key: str) -> list[str]:
        entry = self._store.get(key.lower())
        return list(entry[1]) if entry else []

    def items(self) -> Iterator[tuple[str, list[str]]]:
        for orig_k, vals in self._store.values():
            yield orig_k, list(vals)

    def clone(self) -> Header:
        return Header(self)

    def to_httpx_list(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for orig_k, vals in self._store.values():
            for v in vals:
                out.append((orig_k, v))
        return out

    def to_grpc_metadata(self) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for lk, (_, vals) in self._store.items():
            for v in vals:
                out.append((lk, v))
        return out

    def __contains__(self, key: object) -> bool:
        if not isinstance(key, str):
            return False
        return key.lower() in self._store

    def __len__(self) -> int:
        return len(self._store)

    def __repr__(self) -> str:
        return f"Header({{k: v for k, v in self.items()}})"


@runtime_checkable
class Transporter(Protocol):
    """Transport context value interface shared by HTTP and gRPC."""

    @property
    def kind(self) -> Kind: ...

    @property
    def endpoint(self) -> str: ...

    @property
    def operation(self) -> str: ...

    @property
    def request_header(self) -> Header: ...

    @property
    def reply_header(self) -> Header: ...


_server_transport_var: ContextVar[Transporter | None] = ContextVar("kratos_server_transport", default=None)
_client_transport_var: ContextVar[Transporter | None] = ContextVar("kratos_client_transport", default=None)


def from_server_context() -> Transporter | None:
    """Return the server Transporter stored in the current async context, if any."""
    return _server_transport_var.get()


def from_client_context() -> Transporter | None:
    """Return the client Transporter stored in the current async context, if any."""
    return _client_transport_var.get()


@contextmanager
def server_transport_context(tr: Transporter) -> Iterator[Transporter]:
    token = _server_transport_var.set(tr)
    try:
        yield tr
    finally:
        _server_transport_var.reset(token)


@contextmanager
def client_transport_context(tr: Transporter) -> Iterator[Transporter]:
    token = _client_transport_var.set(tr)
    try:
        yield tr
    finally:
        _client_transport_var.reset(token)


__all__ = [
    "Server",
    "Endpointer",
    "parse_host_port",
    "extract_host_port",
    "Kind",
    "Header",
    "Transporter",
    "from_server_context",
    "from_client_context",
    "server_transport_context",
    "client_transport_context",
]
