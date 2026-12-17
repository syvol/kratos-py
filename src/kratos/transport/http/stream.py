"""HTTP streaming clients (SSE & WebSocket) matching go-kratos/transport/http/stream.go."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Generic, TypeVar

import httpx
from google.api import httpbody_pb2

from kratos import encoding, errors
from kratos.errors import errors_pb2
from kratos.metadata import Metadata
from kratos.transport.base import Header
from kratos.transport.http.calloption import CallOption, ContentType
from kratos.transport.http.codec import body_content_type, default_stream_codec, is_http_body
from kratos.transport.http.path import build_path

if TYPE_CHECKING:
    from kratos.transport.http.client import Client

TReq = TypeVar("TReq")
TReply = TypeVar("TReply")

SSE_CONTENT_TYPE = "text/event-stream"

WEBSOCKET_CONTROL_PREFIX = "\x1e"
WEBSOCKET_CONTROL_END = WEBSOCKET_CONTROL_PREFIX + "end"
WEBSOCKET_CONTROL_ERROR = WEBSOCKET_CONTROL_PREFIX + "error:"


def _marshal_stream_message(v: Any, codec: encoding.Codec | None) -> bytes:
    if isinstance(v, httpbody_pb2.HttpBody):
        return bytes(v.data)
    c = codec if codec is not None else default_stream_codec()
    return c.marshal(v)


def _unmarshal_stream_message(data: bytes, target: Any, codec: encoding.Codec | None) -> Any:
    if is_http_body(target):
        body = target if isinstance(target, httpbody_pb2.HttpBody) else httpbody_pb2.HttpBody()
        body.data = data
        return body
    c = codec if codec is not None else default_stream_codec()
    return c.unmarshal(data, target)


def _metadata_from_header(header: Header) -> Metadata:
    md = Metadata()
    for k, vals in header.items():
        for v in vals:
            md.add(k, v)
    return md


class SSEClientStream(Generic[TReply]):
    """Async SSE stream for HTTP server-streaming RPCs."""

    def __init__(
        self,
        response: httpx.Response,
        reply_type: type[TReply],
        decoder: encoding.Codec,
        *,
        on_close: Callable[[BaseException | None], None] | None = None,
    ) -> None:
        self._res = response
        self._reply_type = reply_type
        self._decoder = decoder
        self._on_close = on_close
        self._line_iter: AsyncIterator[str] = response.aiter_lines()
        self._closed = False
        self._header = Header(response.headers.multi_items())

    def header(self) -> Metadata:
        return _metadata_from_header(self._header)

    async def _read_event(self) -> tuple[str, bytes] | None:
        event = ""
        data_lines: list[str] = []
        async for line in self._line_iter:
            if line == "":
                if event == "" and not data_lines:
                    continue
                return event, "\n".join(data_lines).encode("utf-8")
            if line.startswith("event:"):
                event = line[len("event:") :].strip()
            elif line.startswith("data:"):
                val = line[len("data:") :]
                if val.startswith(" "):
                    val = val[1:]
                data_lines.append(val)
        if event != "" or data_lines:
            return event, "\n".join(data_lines).encode("utf-8")
        return None

    async def recv(self) -> TReply | None:
        """Receive the next decoded SSE message, or None on clean EOF."""
        if self._closed:
            return None
        while True:
            try:
                ev = await self._read_event()
            except BaseException as exc:
                await self.close(exc)
                raise
            if ev is None:
                await self.close(None)
                return None

            event_name, payload = ev
            if event_name in ("", "message"):
                try:
                    return _unmarshal_stream_message(payload, self._reply_type, self._decoder)
                except BaseException as exc:
                    await self.close(exc)
                    raise
            if event_name == "error":
                err: errors.Error
                try:
                    st = _unmarshal_stream_message(payload, errors_pb2.Status, self._decoder)
                    if isinstance(st, errors_pb2.Status) and (st.code or st.reason or st.message):
                        err = errors.Error.from_proto(st, http_code=st.code or 500)
                    else:
                        err = errors.internal_server("SSE_ERROR", payload.decode("utf-8", errors="replace"))
                except Exception:
                    err = errors.internal_server("SSE_ERROR", payload.decode("utf-8", errors="replace"))
                await self.close(err)
                raise err

    async def close(self, err: BaseException | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await self._res.aclose()
        finally:
            if self._on_close is not None:
                self._on_close(err)

    def __aiter__(self) -> AsyncIterator[TReply]:
        return self

    async def __anext__(self) -> TReply:
        msg = await self.recv()
        if msg is None:
            raise StopAsyncIteration
        return msg

    async def __aenter__(self) -> SSEClientStream[TReply]:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close(exc)


class WebSocketClientStream(Generic[TReq, TReply]):
    """Async WebSocket stream for HTTP client-streaming and bidirectional-streaming RPCs."""

    def __init__(
        self,
        conn: Any,
        reply_type: type[TReply],
        encoder: encoding.Codec,
        decoder: encoding.Codec,
        *,
        response_headers: Header | None = None,
        on_close: Callable[[BaseException | None], None] | None = None,
    ) -> None:
        self._conn = conn
        self._reply_type = reply_type
        self._encoder = encoder
        self._decoder = decoder
        self._header = response_headers if response_headers is not None else Header()
        self._on_close = on_close
        self._send_closed = False
        self._closed = False

    def header(self) -> Metadata:
        return _metadata_from_header(self._header)

    async def send(self, msg: TReq) -> None:
        """Send a single message frame over the WebSocket stream."""
        if self._send_closed:
            raise errors.internal_server("STREAM_CLOSED", "websocket client stream send side is closed")
        if self._closed:
            raise errors.internal_server("STREAM_CLOSED", "websocket client stream is closed")
        data = _marshal_stream_message(msg, self._encoder)
        if isinstance(msg, httpbody_pb2.HttpBody):
            await self._conn.send(data)
        else:
            await self._conn.send(data.decode("utf-8"))

    async def close_send(self) -> None:
        """Signal end-of-client-stream via go-kratos control frame '\\x1eend'."""
        if self._send_closed or self._closed:
            return
        self._send_closed = True
        await self._conn.send(WEBSOCKET_CONTROL_END)

    async def recv(self) -> TReply | None:
        """Receive the next server message frame, or None on clean EOF."""
        if self._closed:
            return None
        from websockets.exceptions import ConnectionClosed, ConnectionClosedOK

        try:
            raw = await self._conn.recv()
        except ConnectionClosedOK:
            await self.close(None)
            return None
        except ConnectionClosed as exc:
            # Normal closure (1000) or going away (1001) maps to EOF matching go-kratos
            if exc.rcvd is not None and exc.rcvd.code in (1000, 1001):
                await self.close(None)
                return None
            kerr = errors.internal_server("WEBSOCKET_CLOSED", str(exc)).with_cause(exc)
            await self.close(kerr)
            raise kerr from exc
        except BaseException as exc:
            await self.close(exc)
            raise

        data = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
        text = raw if isinstance(raw, str) else data.decode("utf-8", errors="replace")

        if text == WEBSOCKET_CONTROL_END:
            await self.close(None)
            return None
        if text.startswith(WEBSOCKET_CONTROL_ERROR):
            err_body = text[len(WEBSOCKET_CONTROL_ERROR) :]
            err: errors.Error
            try:
                st = _unmarshal_stream_message(err_body.encode("utf-8"), errors_pb2.Status, self._decoder)
                if isinstance(st, errors_pb2.Status) and (st.code or st.reason or st.message):
                    err = errors.Error.from_proto(st, http_code=st.code or 500)
                else:
                    err = errors.internal_server("WEBSOCKET_ERROR", err_body)
            except Exception:
                err = errors.internal_server("WEBSOCKET_ERROR", err_body)
            await self.close(err)
            raise err

        try:
            return _unmarshal_stream_message(data, self._reply_type, self._decoder)
        except BaseException as exc:
            await self.close(exc)
            raise

    async def close_and_recv(self) -> TReply:
        """Half-close client send side and receive the single final reply (client-streaming)."""
        await self.close_send()
        try:
            msg = await self.recv()
            if msg is None:
                raise errors.internal_server("STREAM_EOF", "unexpected EOF before receiving reply")
            return msg
        finally:
            await self.close(None)

    async def close(self, err: BaseException | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        self._send_closed = True
        try:
            await self._conn.close()
        except Exception:
            pass
        finally:
            if self._on_close is not None:
                self._on_close(err)

    def __aiter__(self) -> AsyncIterator[TReply]:
        return self

    async def __anext__(self) -> TReply:
        msg = await self.recv()
        if msg is None:
            raise StopAsyncIteration
        return msg

    async def __aenter__(self) -> WebSocketClientStream[TReq, TReply]:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close(exc)


class LazyWebSocketClientStream(Generic[TReq, TReply]):
    """Lazy-opening WebSocket stream wrapper used by generated HTTP clients.

    Matches go-kratos protoc-gen-go-http client-streaming/bidi-streaming behavior:
    defers path building and WebSocket handshake until the first send() (or recv()/close_send()).
    """

    def __init__(
        self,
        client: Client,
        pattern: str,
        reply_type: type[TReply],
        opts: Sequence[CallOption],
        *,
        has_body: bool = False,
        body_field: str = "",
        body_query_name: str = "",
        body_message: bool = False,
        body_http_body: bool = False,
        timeout: float | None = None,
        headers: Mapping[str, str] | None = None,
        metadata: Mapping[str, str | Sequence[str]] | None = None,
    ) -> None:
        self._client = client
        self._pattern = pattern
        self._reply_type = reply_type
        self._opts = list(opts)
        self._has_body = has_body
        self._body_field = body_field
        self._body_query_name = body_query_name
        self._body_message = body_message
        self._body_http_body = body_http_body
        self._timeout = timeout
        self._headers = headers
        self._metadata = metadata
        self._stream: WebSocketClientStream[Any, TReply] | None = None

    async def _open(self, first_msg: TReq | None) -> WebSocketClientStream[Any, TReply]:
        if self._stream is not None:
            return self._stream

        call_opts = list(self._opts)
        if self._body_http_body and first_msg is not None:
            payload = getattr(first_msg, self._body_field) if self._body_field and self._body_field != "*" else first_msg
            call_opts.insert(0, ContentType(body_content_type(payload)))

        if self._has_body:
            if self._body_field in ("*", ""):
                path = build_path(self._pattern, first_msg)
            else:
                path = build_path(
                    self._pattern,
                    first_msg,
                    query_params=True,
                    omit_fields=(self._body_query_name,),
                )
        else:
            path = build_path(self._pattern, first_msg, query_params=True)

        self._stream = await self._client.websocket(
            path,
            self._reply_type,
            *call_opts,
            timeout=self._timeout,
            headers=self._headers,
            metadata=self._metadata,
        )
        return self._stream

    def header(self) -> Metadata:
        if self._stream is None:
            return Metadata()
        return self._stream.header()

    async def send(self, msg: TReq) -> None:
        stream = await self._open(msg)
        payload: Any = getattr(msg, self._body_field) if self._body_message and self._body_field else msg
        await stream.send(payload)

    async def close_send(self) -> None:
        stream = await self._open(None)
        await stream.close_send()

    async def recv(self) -> TReply | None:
        stream = await self._open(None)
        return await stream.recv()

    async def close_and_recv(self) -> TReply:
        stream = await self._open(None)
        return await stream.close_and_recv()

    async def close(self, err: BaseException | None = None) -> None:
        if self._stream is not None:
            await self._stream.close(err)

    def __aiter__(self) -> AsyncIterator[TReply]:
        return self

    async def __anext__(self) -> TReply:
        msg = await self.recv()
        if msg is None:
            raise StopAsyncIteration
        return msg

    async def __aenter__(self) -> LazyWebSocketClientStream[TReq, TReply]:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close(exc)


__all__ = [
    "SSE_CONTENT_TYPE",
    "WEBSOCKET_CONTROL_PREFIX",
    "WEBSOCKET_CONTROL_END",
    "WEBSOCKET_CONTROL_ERROR",
    "SSEClientStream",
    "WebSocketClientStream",
    "LazyWebSocketClientStream",
]
