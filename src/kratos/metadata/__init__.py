"""Kratos metadata package."""

from kratos.metadata.metadata import (
    Metadata,
    append_to_client_context,
    client_context,
    from_client_context,
    from_server_context,
    merge_to_client_context,
    server_context,
)

__all__ = [
    "Metadata",
    "from_server_context",
    "from_client_context",
    "server_context",
    "client_context",
    "append_to_client_context",
    "merge_to_client_context",
]
