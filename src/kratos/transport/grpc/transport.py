"""gRPC transport context object matching go-kratos/transport/grpc/transport.go."""

from __future__ import annotations

from collections.abc import Sequence

from kratos.selector.base import NodeFilter
from kratos.transport.base import Header, Kind


class GRPCTransport:
    """Transporter implementation for gRPC client/server RPCs."""

    def __init__(
        self,
        *,
        endpoint: str,
        operation: str,
        request_header: Header | None = None,
        reply_header: Header | None = None,
        node_filters: Sequence[NodeFilter] = (),
    ) -> None:
        self._endpoint = endpoint
        self._operation = operation
        self._request_header = request_header if request_header is not None else Header()
        self._reply_header = reply_header if reply_header is not None else Header()
        self._node_filters: list[NodeFilter] = list(node_filters)

    @property
    def kind(self) -> Kind:
        return Kind.GRPC

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def operation(self) -> str:
        return self._operation

    @property
    def request_header(self) -> Header:
        return self._request_header

    @property
    def reply_header(self) -> Header:
        return self._reply_header

    @reply_header.setter
    def reply_header(self, value: Header) -> None:
        self._reply_header = value

    @property
    def node_filters(self) -> list[NodeFilter]:
        return self._node_filters


__all__ = ["GRPCTransport"]
