"""HTTP transport context object matching go-kratos/transport/http/transport.go."""

from __future__ import annotations

import httpx

from kratos.transport.base import Header, Kind

SUPPORT_PACKAGE_IS_VERSION_3 = True


class HTTPTransport:
    """Transporter implementation for HTTP client/server requests."""

    def __init__(
        self,
        *,
        endpoint: str,
        operation: str,
        request_header: Header | None = None,
        reply_header: Header | None = None,
        path_template: str = "",
        method: str = "",
        request: httpx.Request | None = None,
    ) -> None:
        self._endpoint = endpoint
        self._operation = operation
        self._request_header = request_header if request_header is not None else Header()
        self._reply_header = reply_header if reply_header is not None else Header()
        self._path_template = path_template
        self._method = method
        self._request = request

    @property
    def kind(self) -> Kind:
        return Kind.HTTP

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def operation(self) -> str:
        return self._operation

    @operation.setter
    def operation(self, value: str) -> None:
        self._operation = value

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
    def path_template(self) -> str:
        return self._path_template

    @property
    def method(self) -> str:
        return self._method

    @property
    def request(self) -> httpx.Request | None:
        return self._request

    @request.setter
    def request(self, value: httpx.Request | None) -> None:
        self._request = value


__all__ = ["SUPPORT_PACKAGE_IS_VERSION_3", "HTTPTransport"]
