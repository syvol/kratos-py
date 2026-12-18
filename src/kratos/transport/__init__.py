"""Kratos transport package."""

from __future__ import annotations

import importlib
from typing import Any

from kratos.transport import http
from kratos.transport.base import (
    Endpointer,
    Header,
    Kind,
    Server,
    Transporter,
    client_transport_context,
    extract_host_port,
    from_client_context,
    from_server_context,
    parse_host_port,
    server_transport_context,
)


def __getattr__(name: str) -> Any:
    if name == "grpc":
        return importlib.import_module("kratos.transport.grpc")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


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
    "http",
    "grpc",
]
