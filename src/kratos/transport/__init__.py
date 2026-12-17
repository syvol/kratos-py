"""Kratos transport package."""

from __future__ import annotations

import importlib
from typing import Any

from kratos.transport import http
from kratos.transport.base import (
    Header,
    Kind,
    Transporter,
    client_transport_context,
    from_client_context,
    from_server_context,
    server_transport_context,
)


def __getattr__(name: str) -> Any:
    if name == "grpc":
        return importlib.import_module("kratos.transport.grpc")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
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
