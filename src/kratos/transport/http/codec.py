"""HTTP request/response/error codecs (client & server) and google.api.HttpBody helpers."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

import httpx
from google.api import httpbody_pb2

from kratos import encoding, errors
from kratos.encoding import form_codec
from kratos.errors import errors_pb2
from kratos.transport.base import Header

EncodeRequestFunc = Callable[[str, Any], bytes]
DecodeResponseFunc = Callable[[httpx.Response, Any], Any]
DecodeErrorFunc = Callable[[httpx.Response], errors.Error | None]

DecodeVarsFunc = Callable[[Mapping[str, Sequence[str] | str], Any], Any]
DecodeQueryFunc = Callable[[Mapping[str, Sequence[str] | str], Any], Any]
DecodeServerRequestFunc = Callable[[Header, bytes, Any], Any]
EncodeServerResponseFunc = Callable[[Header, Header, int, Any], tuple[int, bytes]]
EncodeServerErrorFunc = Callable[[Header, Header, BaseException], tuple[int, bytes]]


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


def codec_for_request(header: Header, header_name: str) -> tuple[encoding.Codec, bool]:
    """Resolve an encoding.Codec from a request header (Accept or Content-Type)."""
    for raw in header.values(header_name):
        for part in raw.split(","):
            ct = part.strip()
            codec = encoding.get_codec(encoding.content_subtype(ct))
            if codec is not None:
                return codec, True
    fallback = encoding.get_codec("json")
    assert fallback is not None
    return fallback, False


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


# ---------- Client-side default codecs ----------


def default_request_encoder(content_type: str, data_in: Any) -> bytes:
    """Encode an HTTP client request body (supports google.api.HttpBody and registered codecs)."""
    if isinstance(data_in, httpbody_pb2.HttpBody):
        return bytes(data_in.data)
    subtype = encoding.content_subtype(content_type)
    codec = encoding.get_codec(subtype)
    if codec is None:
        raise errors.bad_request("CODEC", f"unregister Content-Type: {content_type}")
    return codec.marshal(data_in)


def default_response_decoder(res: httpx.Response, out_target: Any) -> Any:
    """Decode an HTTP client response body into out_target (class or instance)."""
    data = res.content
    if is_http_body(out_target):
        body = out_target if isinstance(out_target, httpbody_pb2.HttpBody) else httpbody_pb2.HttpBody()
        body.content_type = res.headers.get("content-type", "")
        body.data = data
        return body
    return codec_for_response(res).unmarshal(data, out_target)


def default_error_decoder(res: httpx.Response) -> errors.Error | None:
    """Decode a non-2xx HTTP client response into a Kratos Error."""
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


# ---------- Server-side default codecs (matching go-kratos/transport/http/codec.go) ----------


def default_request_vars(vars_map: Mapping[str, Sequence[str] | str], target: Any) -> Any:
    """Decode URL path variables into target message."""
    try:
        return form_codec.decode_values(target, vars_map)
    except Exception as exc:
        raise errors.bad_request("CODEC", str(exc)).with_cause(exc) from exc


def default_request_query(query_map: Mapping[str, Sequence[str] | str], target: Any) -> Any:
    """Decode URL query parameters into target message."""
    try:
        return form_codec.decode_values(target, query_map)
    except Exception as exc:
        raise errors.bad_request("CODEC", str(exc)).with_cause(exc) from exc


def default_request_decoder(header: Header, data: bytes, target: Any) -> Any:
    """Decode an incoming HTTP server request body into target."""
    if is_http_body(target):
        body = target if isinstance(target, httpbody_pb2.HttpBody) else httpbody_pb2.HttpBody()
        body.content_type = header.get("Content-Type")
        body.data = data
        return body

    if not data:
        return target() if isinstance(target, type) else target

    ct = header.get("Content-Type")
    if not ct:
        codec = encoding.get_codec("json")
        assert codec is not None
    else:
        codec, ok = codec_for_request(header, "Content-Type")
        if not ok:
            raise errors.bad_request("CODEC", f"unregister Content-Type: {ct}")

    try:
        return codec.unmarshal(data, target)
    except Exception as exc:
        raise errors.bad_request("CODEC", f"body unmarshal {exc}").with_cause(exc) from exc


def default_response_encoder(
    req_header: Header,
    reply_header: Header,
    status_code: int,
    v: Any,
) -> tuple[int, bytes]:
    """Encode a server handler response object into HTTP status code and body bytes."""
    if v is None:
        return status_code, b""
    if isinstance(v, httpbody_pb2.HttpBody):
        reply_header.set("Content-Type", body_content_type(v))
        return status_code, bytes(v.data)
    codec, _ = codec_for_request(req_header, "Accept")
    data = codec.marshal(v)
    reply_header.set("Content-Type", f"application/{codec.name}")
    return status_code, data


def default_error_encoder(
    req_header: Header,
    reply_header: Header,
    err: BaseException,
) -> tuple[int, bytes]:
    """Encode an exception into a Kratos HTTP error response."""
    se = errors.from_error(err)
    if se is None:
        se = errors.internal_server(errors.UNKNOWN_REASON, str(err))
    codec, _ = codec_for_request(req_header, "Accept")
    try:
        data = codec.marshal(se.to_proto())
    except Exception:
        json_codec = encoding.get_codec("json")
        assert json_codec is not None
        data = json_codec.marshal(
            {
                "code": se.code,
                "reason": se.reason,
                "message": se.message,
                "metadata": se.metadata,
            }
        )
        reply_header.set("Content-Type", "application/json")
        return se.code, data
    reply_header.set("Content-Type", f"application/{codec.name}")
    return se.code, data


__all__ = [
    "EncodeRequestFunc",
    "DecodeResponseFunc",
    "DecodeErrorFunc",
    "DecodeVarsFunc",
    "DecodeQueryFunc",
    "DecodeServerRequestFunc",
    "EncodeServerResponseFunc",
    "EncodeServerErrorFunc",
    "is_http_body",
    "body_content_type",
    "codec_for_response",
    "codec_for_request",
    "default_stream_codec",
    "stream_codec_from_headers",
    "default_request_encoder",
    "default_response_decoder",
    "default_error_decoder",
    "default_request_vars",
    "default_request_query",
    "default_request_decoder",
    "default_response_encoder",
    "default_error_encoder",
]
