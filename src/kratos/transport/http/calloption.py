"""Per-call HTTP CallOption types matching go-kratos/transport/http/calloption.go."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import re

import httpx

from kratos.metadata import Metadata
from kratos.selector.base import NodeFilter
from kratos.transport.base import Header

CONTENT_TYPE_JSON = "application/json"
SCHEME_DISCOVERY = "discovery"
SCHEME_KUBERNETES = "kubernetes"
SCHEME_HTTP = "http"
SCHEME_HTTPS = "https"

_DISCOVERY_URI_RE = re.compile(r"^([a-zA-Z][a-zA-Z0-9+.-]*)://(.*)$")


def is_discovery_scheme(scheme: str) -> bool:
    """Return True if ``scheme`` is a Kratos service-discovery scheme (``discovery`` or ``kubernetes``)."""
    return scheme in (SCHEME_DISCOVERY, SCHEME_KUBERNETES)


def parse_discovery_endpoint(raw_endpoint: str) -> tuple[str, str] | None:
    """Parse ``kubernetes://...`` or ``discovery:///...`` endpoints without relying on host:port URL parsing.

    ``kubernetes://`` strictly uses two-slash form (``kubernetes://<service>[.<namespace>][:<port>]``).
    """
    raw = raw_endpoint.strip()
    m = _DISCOVERY_URI_RE.match(raw)
    if m is None:
        return None
    scheme = m.group(1).lower()
    if not is_discovery_scheme(scheme):
        return None
    rest = m.group(2)
    if scheme == SCHEME_KUBERNETES:
        if rest.startswith("/") or not rest.strip():
            raise ValueError(
                f"Invalid kubernetes:// endpoint {raw_endpoint!r}: "
                "expected 'kubernetes://<service>[.<namespace>][:<port>]'"
            )
        return scheme, rest.strip()
    target = (rest[1:] if rest.startswith("/") else rest).strip()
    if not target:
        raise ValueError(f"Invalid {scheme}:// endpoint {raw_endpoint!r}: missing service target")
    return scheme, target


@dataclass
class CallInfo:
    """Mutable per-call configuration populated by CallOptions."""

    content_type: str = CONTENT_TYPE_JSON
    content_type_set: bool = False
    accept: str = ""
    operation: str = ""
    path_template: str = ""
    request_headers: Header = field(default_factory=Header)
    response_headers_out: Header | None = None
    timeout: float | None = None
    node_filters: list[NodeFilter] = field(default_factory=list)
    metadata: Metadata | None = None


def default_call_info(path: str) -> CallInfo:
    return CallInfo(
        content_type=CONTENT_TYPE_JSON,
        operation=path,
        path_template=path,
    )


class CallOption:
    """Base class for HTTP per-call options."""

    def before(self, info: CallInfo) -> None:
        return None

    def after(self, info: CallInfo, response: httpx.Response | None) -> None:
        return None


class ContentType(CallOption):
    """Set the request Content-Type header."""

    def __init__(self, content_type: str) -> None:
        self.content_type = content_type

    def before(self, info: CallInfo) -> None:
        info.content_type = self.content_type
        info.content_type_set = True


class Accept(CallOption):
    """Set the request Accept header."""

    def __init__(self, content_type: str) -> None:
        self.content_type = content_type

    def before(self, info: CallInfo) -> None:
        info.accept = self.content_type


class Operation(CallOption):
    """Set the Kratos operation name (e.g. '/helloworld.v1.Greeter/SayHello')."""

    def __init__(self, operation: str) -> None:
        self.operation = operation

    def before(self, info: CallInfo) -> None:
        info.operation = self.operation


class PathTemplate(CallOption):
    """Set the HTTP path template pattern (e.g. '/v1/items/{id}')."""

    def __init__(self, pattern: str) -> None:
        self.pattern = pattern

    def before(self, info: CallInfo) -> None:
        info.path_template = self.pattern


class HeaderOut(CallOption):
    """Capture HTTP response headers into the provided Header carrier (and send any pre-set headers)."""

    def __init__(self, header: Header) -> None:
        self.header = header

    def before(self, info: CallInfo) -> None:
        for k, vals in self.header.items():
            for v in vals:
                info.request_headers.add(k, v)
        info.response_headers_out = self.header

    def after(self, info: CallInfo, response: httpx.Response | None) -> None:
        if response is not None:
            self.header._store.clear()
            for k, v in response.headers.multi_items():
                self.header.add(k, v)


class RequestHeaders(CallOption):
    """Add custom HTTP request headers for a single call."""

    def __init__(self, headers: Header | Mapping[str, str | Sequence[str]]) -> None:
        self.headers = Header(headers)

    def before(self, info: CallInfo) -> None:
        for k, vals in self.headers.items():
            for v in vals:
                info.request_headers.add(k, v)


class Timeout(CallOption):
    """Override request timeout (in seconds) for a single call."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds

    def before(self, info: CallInfo) -> None:
        info.timeout = self.seconds


class WithCallNodeFilters(CallOption):
    """Add per-call Selector NodeFilters."""

    def __init__(self, *filters: NodeFilter) -> None:
        self.filters = list(filters)

    def before(self, info: CallInfo) -> None:
        info.node_filters.extend(self.filters)


class WithCallMetadata(CallOption):
    """Merge per-call Kratos client metadata for this call."""

    def __init__(self, md: Metadata | Mapping[str, str | Sequence[str]]) -> None:
        self.md = Metadata(md)

    def before(self, info: CallInfo) -> None:
        if info.metadata is None:
            info.metadata = self.md.clone()
        else:
            for k, vals in self.md.items():
                for v in vals:
                    info.metadata.add(k, v)


__all__ = [
    "CONTENT_TYPE_JSON",
    "SCHEME_DISCOVERY",
    "SCHEME_KUBERNETES",
    "SCHEME_HTTP",
    "SCHEME_HTTPS",
    "is_discovery_scheme",
    "parse_discovery_endpoint",
    "CallInfo",
    "default_call_info",
    "CallOption",
    "ContentType",
    "Accept",
    "Operation",
    "PathTemplate",
    "HeaderOut",
    "RequestHeaders",
    "Timeout",
    "WithCallNodeFilters",
    "WithCallMetadata",
]
