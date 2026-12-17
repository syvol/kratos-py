"""HTTP request/response/error codecs and google.api.HttpBody helpers."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
from google.api import httpbody_pb2

from kratos import encoding, errors
from kratos.errors import errors_pb2
from kratos.transport.base import Header

EncodeRequestFunc = Callable[[str, Any], bytes]
DecodeResponseFunc = Callable[[httpx.Response, Any], Any]
DecodeErrorFunc = Callable[[httpx.Response], errors.Error | None]


def is_http_body(v: Any) -> bool:
    """Return True if v is a google.api.HttpBody instance or class."""
    return isinstance(v, httpbody_pb2.HttpBody) or (
        isinstance(v, type) and issubclass(v, httpbody_pb2.HttpBody)
    )


def body_content_type(v: Any) -> str:
    """Return the content_type from a google.api.HttpBody message, defaulting to octet-stream."""
    if isinstance(v, httpbody_pb2.HttpBody) and v.content_type:
        return v.content_type
    return "application/octet-stream"


def codec_for_response(res: httpx.Response) -> encoding.Codec:
    """Resolve an encoding.Codec from response Content-Type, falling back to json."""
    ct = res.headers.get("content-type", "")
    codec = encoding.get_codec(encoding.content_subtype(ct))
    if codec is not None:
        return codec
    fallback = encoding.get_codec("json")
    assert fallback is not None
    return fallback


def default_stream_codec() -> encoding.Codec:
    """Default codec for SSE / WebSocket stream frames (protojson, fallback json)."""
    codec = encoding.get_codec("protojson")
    if codec is not None:
        return codec
    fallback = encoding.get_codec("json")
    assert fallback is not None
    return fallback


def stream_codec_from_headers(header: Header, *names: str) -> encoding.Codec:
    """Select a stream Codec by inspecting header names in priority order."""
    for name in names:
        for raw in header.values(name):
            for part in raw.split(","):
                ct = part.strip()
                codec = encoding.get_codec(encoding.content_subtype(ct))
                if codec is not None:
                    return codec
    return default_stream_codec()


def default_request_encoder(content_type: str, data_in: Any) -> bytes:
    """Encode an HTTP request body (supports google.api.HttpBody and registered codecs)."""
    if isinstance(data_in, httpbody_pb2.HttpBody):
        return bytes(data_in.data)
    subtype = encoding.content_subtype(content_type)
    codec = encoding.get_codec(subtype)
    if codec is None:
        raise errors.bad_request("CODEC", f"unregister Content-Type: {content_type}")
    return codec.marshal(data_in)


def default_response_decoder(res: httpx.Response, out_target: Any) -> Any:
    """Decode an HTTP response body into out_target (class or instance)."""
    data = res.content
    if is_http_body(out_target):
        body = out_target if isinstance(out_target, httpbody_pb2.HttpBody) else httpbody_pb2.HttpBody()
        body.content_type = res.headers.get("content-type", "")
        body.data = data
        return body
    return codec_for_response(res).unmarshal(data, out_target)


def default_error_decoder(res: httpx.Response) -> errors.Error | None:
    """Decode a non-2xx HTTP response into a Kratos Error."""
    if 200 <= res.status_code <= 299:
        return None
    data = res.content
    if data:
        try:
            st = codec_for_response(res).unmarshal(data, errors_pb2.Status)
            if isinstance(st, errors_pb2.Status):
                return errors.Error.from_proto(st, http_code=res.status_code)
        except Exception as exc:
            return errors.new(
                res.status_code,
                errors.UNKNOWN_REASON,
                data.decode("utf-8", errors="replace"),
            ).with_cause(exc)
    return errors.new(res.status_code, errors.UNKNOWN_REASON, res.reason_phrase or "")


__all__ = [
    "EncodeRequestFunc",
    "DecodeResponseFunc",
    "DecodeErrorFunc",
    "is_http_body",
    "body_content_type",
    "codec_for_response",
    "default_stream_codec",
    "stream_codec_from_headers",
    "default_request_encoder",
    "default_response_decoder",
    "default_error_decoder",
]
