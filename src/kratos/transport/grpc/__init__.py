"""Kratos gRPC transport package."""

from kratos.transport.grpc.channel import ClientChannel, new_client
from kratos.transport.grpc.transport import GRPCTransport

__all__ = [
    "GRPCTransport",
    "ClientChannel",
    "new_client",
]
