"""Async HTTP Client matching go-kratos/transport/http/client.go + stream.go."""

from __future__ import annotations

import ssl
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any, TypeVar
from urllib.parse import urlparse

import httpx

from kratos import errors, middleware, selector
from kratos.metadata import merge_to_client_context
from kratos.registry.base import Discovery
from kratos.selector.base import DoneFunc, DoneInfo, NodeFilter, peer_context
from kratos.selector.resolver import Resolver
from kratos.transport.base import Header, client_transport_context
from kratos.transport.http.calloption import (
    SCHEME_DISCOVERY,
    SCHEME_HTTP,
    SCHEME_HTTPS,
    SCHEME_KUBERNETES,
    CallInfo,
    CallOption,
    default_call_info,
    is_discovery_scheme,
    parse_discovery_endpoint,
)
from kratos.transport.http.codec import (
    DecodeErrorFunc,
    DecodeResponseFunc,
    EncodeRequestFunc,
    default_error_decoder,
    default_request_encoder,
    default_response_decoder,
    stream_codec_from_headers,
)
from kratos.transport.http.stream import SSEClientStream, WebSocketClientStream
from kratos.transport.http.transport import HTTPTransport

TReply = TypeVar("TReply")


@dataclass
class Target:
    scheme: str
    authority: str
    endpoint: str


def parse_target(endpoint: str, *, insecure: bool) -> Target:
    disc = parse_discovery_endpoint(endpoint)
    if disc is not None:
        return Target(scheme=disc[0], authority="", endpoint=disc[1])
    raw = endpoint.strip()
    if "://" not in raw:
        prefix = SCHEME_HTTP if insecure else SCHEME_HTTPS
        raw = f"{prefix}://{raw}"
    parsed = urlparse(raw)
    ep = parsed.path[1:] if len(parsed.path) > 1 else ""
    return Target(scheme=parsed.scheme, authority=parsed.netloc, endpoint=ep)


class Client:
    """Async Kratos HTTP transport client supporting Unary, SSE, WebSocket, Middleware, and Discovery."""

    def __init__(
        self,
        endpoint: str,
        *,
        timeout: float = 2.0,
        tls_context: ssl.SSLContext | bool | None = None,
        user_agent: str = "",
        middlewares: Sequence[middleware.Middleware] = (),
        discovery: Discovery | None = None,
        selector_builder: selector.Builder | None = None,
        node_filters: Sequence[NodeFilter] = (),
        subset_size: int = 25,
        block: bool = False,
        encoder: EncodeRequestFunc = default_request_encoder,
        decoder: DecodeResponseFunc = default_response_decoder,
        error_decoder: DecodeErrorFunc = default_error_decoder,
        httpx_transport: httpx.AsyncBaseTransport | None = None,
        http2: bool = False,
    ) -> None:
        self._endpoint = endpoint
        self._timeout = timeout
        self._tls_context = tls_context
        self._user_agent = user_agent
        self._middlewares = list(middlewares)
        self._discovery = discovery
        self._node_filters = list(node_filters)
        self._subset_size = subset_size
        self._block = block
        self._encoder = encoder
        self._decoder = decoder
        self._error_decoder = error_decoder

        # Determine insecure flag
        if tls_context is False:
            self._insecure = True
        elif isinstance(tls_context, ssl.SSLContext) or tls_context is True:
            self._insecure = False
        else:
            self._insecure = not endpoint.strip().lower().startswith("https://")

        self._target = parse_target(endpoint, insecure=self._insecure)
        if self._target.scheme == SCHEME_HTTPS:
            self._insecure = False

        builder = selector_builder if selector_builder is not None else selector.global_selector()
        self._selector: selector.Selector = builder.build()
        self._resolver: Resolver | None = None
        self._owned_discovery: Any = None
        if is_discovery_scheme(self._target.scheme):
            if self._target.scheme == SCHEME_DISCOVERY and self._discovery is not None:
                from kratos.contrib.registry.kubernetes import KubeDiscovery

                if isinstance(self._discovery, KubeDiscovery):
                    raise ValueError(
                        "KubeDiscovery uses the 'kubernetes://' scheme "
                        "(e.g. 'kubernetes://service.namespace:port'), not 'discovery:///'"
                    )
            if self._discovery is None:
                if self._target.scheme == SCHEME_KUBERNETES:
                    from kratos.contrib.registry.kubernetes import KubeDiscovery

                    self._owned_discovery = KubeDiscovery()
                    self._discovery = self._owned_discovery
                else:
                    raise ValueError(
                        f"{self._target.scheme}:/// endpoint {endpoint!r} requires a discovery instance"
                    )
            self._resolver = Resolver(
                self._discovery,
                self._target.endpoint,
                SCHEME_HTTP,
                self._selector,
                insecure=self._insecure,
                subset_size=self._subset_size,
            )

        verify: ssl.SSLContext | bool = True
        if isinstance(tls_context, ssl.SSLContext):
            verify = tls_context
        elif isinstance(tls_context, bool):
            verify = tls_context

        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout) if timeout and timeout > 0 else None,
            verify=verify,
            transport=httpx_transport,
            http2=http2,
        )
        self._started = False
        self._closed = False

    async def start(self) -> None:
        """Start discovery resolver if configured with discovery:/// endpoint."""
        if self._started:
            return
        self._started = True
        if self._resolver is not None:
            await self._resolver.start(block=self._block, timeout=self._timeout)

    async def close(self) -> None:
        """Close the HTTP client pool and discovery watcher."""
        if self._closed:
            return
        self._closed = True
        if self._resolver is not None:
            await self._resolver.close()
        if self._owned_discovery is not None:
            await self._owned_discovery.close()
        await self._http.aclose()

    async def __aenter__(self) -> Client:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    def _prepare_call_info(
        self,
        path: str,
        opts: Sequence[CallOption],
        *,
        timeout: float | None = None,
        headers: Mapping[str, str] | None = None,
        metadata: Mapping[str, str | Sequence[str]] | None = None,
    ) -> CallInfo:
        info = default_call_info(path)
        for opt in opts:
            opt.before(info)
        if timeout is not None:
            info.timeout = timeout
        if headers:
            for k, v in headers.items():
                info.request_headers.add(k, v)
        if metadata:
            from kratos.metadata import Metadata

            extra_md = Metadata(metadata)
            if info.metadata is None:
                info.metadata = extra_md
            else:
                for k, vals in extra_md.items():
                    for v in vals:
                        info.metadata.add(k, v)
        return info

    def _select_node(self, call_filters: Sequence[NodeFilter]) -> tuple[str, str, DoneFunc | None]:
        if self._resolver is None:
            return self._target.scheme, self._target.authority, None
        filters = [*self._node_filters, *call_filters]
        try:
            node, done = self._selector.select(node_filters=filters)
        except Exception as exc:
            raise errors.service_unavailable("NODE_NOT_FOUND", str(exc)).with_cause(exc) from exc
        scheme = SCHEME_HTTP if self._insecure else SCHEME_HTTPS
        return scheme, node.address, done

    def _build_initial_headers(
        self,
        info: CallInfo,
        *,
        content_type: str = "",
    ) -> Header:
        hdr = info.request_headers.clone()
        if content_type:
            hdr.set("Content-Type", content_type)
        if info.accept:
            hdr.set("Accept", info.accept)
        if self._user_agent:
            hdr.set("User-Agent", self._user_agent)
        return hdr

    async def invoke(
        self,
        method: str,
        path: str,
        args: Any,
        reply_type: type[TReply],
        *opts: CallOption,
        timeout: float | None = None,
        headers: Mapping[str, str] | None = None,
        metadata: Mapping[str, str | Sequence[str]] | None = None,
    ) -> TReply:
        """Perform a unary RPC over HTTP."""
        await self.start()
        info = self._prepare_call_info(path, opts, timeout=timeout, headers=headers, metadata=metadata)

        body_bytes: bytes | None = None
        content_type = ""
        if args is not None:
            body_bytes = self._encoder(info.content_type, args)
            content_type = info.content_type

        req_header = self._build_initial_headers(info, content_type=content_type)
        tr = HTTPTransport(
            endpoint=self._endpoint,
            operation=info.operation,
            request_header=req_header,
            path_template=info.path_template,
            method=method.upper(),
        )

        async def _inner(_req_arg: Any) -> TReply:
            scheme, authority, done = self._select_node(info.node_filters)
            url = f"{scheme}://{authority}{path}"
            eff_timeout = info.timeout if info.timeout is not None else self._timeout
            httpx_timeout = httpx.Timeout(eff_timeout) if eff_timeout and eff_timeout > 0 else None

            httpx_req = self._http.build_request(
                method=method.upper(),
                url=url,
                content=body_bytes,
                headers=tr.request_header.to_httpx_list(),
                timeout=httpx_timeout,
            )
            tr.request = httpx_req

            res: httpx.Response | None = None
            err: BaseException | None = None
            try:
                res = await self._http.send(httpx_req)
                tr.reply_header = Header(res.headers.multi_items())
                for opt in opts:
                    opt.after(info, res)
                err = self._error_decoder(res)
                if err is not None:
                    raise err
                return self._decoder(res, reply_type)
            except BaseException as exc:
                if err is None:
                    err = exc
                raise
            finally:
                if done is not None:
                    done(DoneInfo(err=err, bytes_sent=True, bytes_received=res is not None))

        h = middleware.chain(*self._middlewares)(_inner) if self._middlewares else _inner
        md_ctx = merge_to_client_context(info.metadata) if info.metadata is not None else nullcontext()
        with client_transport_context(tr), peer_context(), md_ctx:
            return await h(args)

    async def do(
        self,
        req: httpx.Request,
        *opts: CallOption,
    ) -> httpx.Response:
        """Send a raw httpx.Request through discovery selection and error decoding."""
        await self.start()
        info = self._prepare_call_info(req.url.path, opts)
        scheme, authority, done = self._select_node(info.node_filters)
        if self._resolver is not None:
            req.url = req.url.copy_with(scheme=scheme, netloc=authority.encode("ascii"))
            req.headers["host"] = authority

        res: httpx.Response | None = None
        err: BaseException | None = None
        try:
            res = await self._http.send(req)
            for opt in opts:
                opt.after(info, res)
            err = self._error_decoder(res)
            if err is not None:
                raise err
            return res
        except BaseException as exc:
            if err is None:
                err = exc
            raise
        finally:
            if done is not None:
                done(DoneInfo(err=err, bytes_sent=True, bytes_received=res is not None))

    async def server_sent_event(
        self,
        method: str,
        path: str,
        args: Any,
        reply_type: type[TReply],
        *opts: CallOption,
        timeout: float | None = None,
        headers: Mapping[str, str] | None = None,
        metadata: Mapping[str, str | Sequence[str]] | None = None,
    ) -> SSEClientStream[TReply]:
        """Open an HTTP server-streaming call receiving SSE events."""
        await self.start()
        info = self._prepare_call_info(path, opts, timeout=timeout, headers=headers, metadata=metadata)

        body_bytes: bytes | None = None
        content_type = ""
        if args is not None:
            body_bytes = self._encoder(info.content_type, args)
            content_type = info.content_type
        elif info.content_type_set:
            content_type = info.content_type

        req_header = self._build_initial_headers(info, content_type=content_type)
        tr = HTTPTransport(
            endpoint=self._endpoint,
            operation=info.operation,
            request_header=req_header,
            path_template=info.path_template,
            method=method.upper(),
        )

        async def _inner(_req_arg: Any) -> SSEClientStream[TReply]:
            scheme, authority, done = self._select_node(info.node_filters)
            url = f"{scheme}://{authority}{path}"
            eff_timeout = info.timeout if info.timeout is not None else self._timeout
            # For SSE streams, disable read timeout once headers arrive unless explicitly overridden
            httpx_timeout = (
                httpx.Timeout(connect=eff_timeout, read=None, write=eff_timeout, pool=eff_timeout)
                if eff_timeout and eff_timeout > 0
                else None
            )

            httpx_req = self._http.build_request(
                method=method.upper(),
                url=url,
                content=body_bytes,
                headers=tr.request_header.to_httpx_list(),
                timeout=httpx_timeout,
            )
            tr.request = httpx_req

            res: httpx.Response | None = None
            try:
                res = await self._http.send(httpx_req, stream=True)
                tr.reply_header = Header(res.headers.multi_items())
                for opt in opts:
                    opt.after(info, res)
                if not (200 <= res.status_code <= 299):
                    await res.aread()
                    err = self._error_decoder(res)
                    await res.aclose()
                    if done is not None:
                        done(DoneInfo(err=err, bytes_sent=True, bytes_received=True))
                    if err is not None:
                        raise err
            except BaseException as exc:
                if res is not None and not res.is_closed:
                    await res.aclose()
                if done is not None and not isinstance(exc, errors.Error):
                    done(DoneInfo(err=exc, bytes_sent=True, bytes_received=res is not None))
                raise

            assert res is not None
            decoder_hdr = Header()
            if info.accept:
                decoder_hdr.set("Accept", info.accept)
            if info.content_type_set:
                decoder_hdr.set("Content-Type", info.content_type)
            stream_decoder = stream_codec_from_headers(decoder_hdr, "Accept", "Content-Type")

            def _on_close(close_err: BaseException | None) -> None:
                if done is not None:
                    done(DoneInfo(err=close_err, bytes_sent=True, bytes_received=True))

            return SSEClientStream(res, reply_type, stream_decoder, on_close=_on_close)

        h = middleware.chain(*self._middlewares)(_inner) if self._middlewares else _inner
        md_ctx = merge_to_client_context(info.metadata) if info.metadata is not None else nullcontext()
        with client_transport_context(tr), peer_context(), md_ctx:
            return await h(args)

    async def websocket(
        self,
        path: str,
        reply_type: type[TReply],
        *opts: CallOption,
        timeout: float | None = None,
        headers: Mapping[str, str] | None = None,
        metadata: Mapping[str, str | Sequence[str]] | None = None,
    ) -> WebSocketClientStream[Any, TReply]:
        """Open an HTTP client-streaming or bidirectional-streaming call over WebSocket."""
        from websockets.asyncio.client import connect as ws_connect

        await self.start()
        info = self._prepare_call_info(path, opts, timeout=timeout, headers=headers, metadata=metadata)
        content_type = info.content_type if info.content_type_set else ""
        req_header = self._build_initial_headers(info, content_type=content_type)

        tr = HTTPTransport(
            endpoint=self._endpoint,
            operation=info.operation,
            request_header=req_header,
            path_template=info.path_template,
            method="GET",
        )

        async def _inner(_req_arg: Any) -> WebSocketClientStream[Any, TReply]:
            scheme, authority, done = self._select_node(info.node_filters)
            ws_scheme = "wss" if scheme == SCHEME_HTTPS else "ws"
            dial_url = f"{ws_scheme}://{authority}{path}"
            eff_timeout = info.timeout if info.timeout is not None else self._timeout

            connect_kwargs: dict[str, Any] = {
                "additional_headers": tr.request_header.to_httpx_list(),
                "open_timeout": eff_timeout if eff_timeout and eff_timeout > 0 else None,
            }
            if ws_scheme == "wss" and isinstance(self._tls_context, ssl.SSLContext):
                connect_kwargs["ssl"] = self._tls_context

            try:
                conn = await ws_connect(dial_url, **connect_kwargs)
            except BaseException as exc:
                if done is not None:
                    done(DoneInfo(err=exc, bytes_sent=False, bytes_received=False))
                raise

            resp_hdr = Header()
            ws_response = getattr(conn, "response", None)
            if ws_response is not None and getattr(ws_response, "headers", None) is not None:
                for k, v in ws_response.headers.raw_items():
                    resp_hdr.add(k, v)
            tr.reply_header = resp_hdr

            codec_hdr = Header()
            if info.accept:
                codec_hdr.set("Accept", info.accept)
            if info.content_type_set:
                codec_hdr.set("Content-Type", info.content_type)
            stream_encoder = stream_codec_from_headers(codec_hdr, "Content-Type", "Accept")
            stream_decoder = stream_codec_from_headers(codec_hdr, "Accept", "Content-Type")

            def _on_close(close_err: BaseException | None) -> None:
                if done is not None:
                    done(DoneInfo(err=close_err, bytes_sent=True, bytes_received=True))

            return WebSocketClientStream(
                conn,
                reply_type,
                stream_encoder,
                stream_decoder,
                response_headers=resp_hdr,
                on_close=_on_close,
            )

        h = middleware.chain(*self._middlewares)(_inner) if self._middlewares else _inner
        md_ctx = merge_to_client_context(info.metadata) if info.metadata is not None else nullcontext()
        with client_transport_context(tr), peer_context(), md_ctx:
            return await h(None)


async def new_client(
    endpoint: str,
    *,
    timeout: float = 2.0,
    tls_context: ssl.SSLContext | bool | None = None,
    user_agent: str = "",
    middlewares: Sequence[middleware.Middleware] = (),
    discovery: Discovery | None = None,
    selector_builder: selector.Builder | None = None,
    node_filters: Sequence[NodeFilter] = (),
    subset_size: int = 25,
    block: bool = False,
    encoder: EncodeRequestFunc = default_request_encoder,
    decoder: DecodeResponseFunc = default_response_decoder,
    error_decoder: DecodeErrorFunc = default_error_decoder,
    httpx_transport: httpx.AsyncBaseTransport | None = None,
    http2: bool = False,
) -> Client:
    """Create and start an async Kratos HTTP Client."""
    client = Client(
        endpoint,
        timeout=timeout,
        tls_context=tls_context,
        user_agent=user_agent,
        middlewares=middlewares,
        discovery=discovery,
        selector_builder=selector_builder,
        node_filters=node_filters,
        subset_size=subset_size,
        block=block,
        encoder=encoder,
        decoder=decoder,
        error_decoder=error_decoder,
        httpx_transport=httpx_transport,
        http2=http2,
    )
    await client.start()
    return client


__all__ = ["Target", "parse_target", "Client", "new_client"]
