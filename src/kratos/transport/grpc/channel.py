"""Async gRPC ClientChannel compatible with unmodified grpcio-tools stubs and Kratos Discovery/Selector."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Callable, Generator, Iterable, Sequence
from contextlib import nullcontext
from typing import Any
from urllib.parse import urlparse

import grpc
import grpc.aio

from kratos import errors, middleware, selector
from kratos.metadata import (
    Metadata,
    client_context,
    from_client_context,
    from_server_context,
    server_context,
)
from kratos.registry.base import Discovery
from kratos.selector.base import DoneFunc, DoneInfo, Node, NodeFilter, peer_context
from kratos.selector.resolver import Resolver
from kratos.transport.base import Header, client_transport_context
from kratos.transport.grpc.transport import GRPCTransport
from kratos.transport.http.calloption import SCHEME_KUBERNETES, parse_discovery_endpoint

_SCHEME_DISCOVERY = "discovery"
_SCHEME_KUBERNETES = SCHEME_KUBERNETES
_SCHEME_GRPC = "grpc"
_SCHEME_GRPCS = "grpcs"


class _HeaderReplyMD:
    def __init__(self, header: Header) -> None:
        self._header = header

    def get(self, key: str) -> str:
        return self._header.get(key)


def _copy_grpc_md_to_header(md: Any, header: Header) -> None:
    if not md:
        return
    for k, v in md:
        if isinstance(v, str):
            header.add(str(k), v)


def _seed_header_from_call_md(md: Any) -> Header:
    hdr = Header()
    if md:
        for k, v in md:
            if isinstance(v, str):
                hdr.add(str(k), v)
    return hdr


def _strip_grpc_scheme(endpoint: str) -> tuple[str, bool]:
    raw = endpoint.strip()
    if raw.startswith("grpcs://"):
        return raw[len("grpcs://") :], True
    if raw.startswith("grpc://"):
        return raw[len("grpc://") :], False
    return raw, False


class _UnaryUnaryCall:
    """Awaitable unary-unary call wrapper supporting Kratos Middleware, Selector, and Error decoding."""

    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request: Any,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
        *,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request = request
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer
        self._timeout = timeout
        self._call_metadata = metadata
        self._credentials = credentials
        self._wait_for_ready = wait_for_ready
        self._compression = compression
        self._raw_call: Any = None
        self._initial_md: Any = None
        self._trailing_md: Any = None
        self._client_md_snapshot: Metadata | None = from_client_context()
        self._server_md_snapshot: Metadata | None = from_server_context()

    async def _execute(self) -> Any:
        await self._channel.start()
        tr = GRPCTransport(
            endpoint=self._channel._endpoint,
            operation=self._method,
            request_header=_seed_header_from_call_md(self._call_metadata),
            node_filters=self._channel._node_filters,
        )
        eff_timeout = self._timeout if self._timeout is not None else (
            self._channel._timeout if self._channel._timeout > 0 else None
        )

        async def _inner(req: Any) -> Any:
            subch, done = self._channel._pick_subchannel(tr.node_filters)
            out_md = tr.request_header.to_grpc_metadata() or None
            call = subch.unary_unary(
                self._method,
                request_serializer=self._request_serializer,
                response_deserializer=self._response_deserializer,
            )(
                req,
                timeout=eff_timeout,
                metadata=out_md,
                credentials=self._credentials,
                wait_for_ready=self._wait_for_ready,
                compression=self._compression,
            )
            self._raw_call = call
            err: BaseException | None = None
            try:
                reply = await call
                self._initial_md = await call.initial_metadata()
                self._trailing_md = await call.trailing_metadata()
                _copy_grpc_md_to_header(self._initial_md, tr.reply_header)
                _copy_grpc_md_to_header(self._trailing_md, tr.reply_header)
                return reply
            except grpc.RpcError as rpc_err:
                kerr = errors.from_error(rpc_err)
                assert kerr is not None
                err = kerr
                raise kerr from rpc_err
            except asyncio.TimeoutError as te:
                kerr = errors.gateway_timeout("DEADLINE_EXCEEDED", str(te)).with_cause(te)
                err = kerr
                raise kerr from te
            except BaseException as exc:
                err = exc
                raise
            finally:
                if done is not None:
                    done(
                        DoneInfo(
                            err=err,
                            reply_md=_HeaderReplyMD(tr.reply_header),
                            bytes_sent=True,
                            bytes_received=err is None,
                        )
                    )

        h = (
            middleware.chain(*self._channel._middlewares)(_inner)
            if self._channel._middlewares
            else _inner
        )
        c_md = from_client_context() or self._client_md_snapshot
        s_md = from_server_context() or self._server_md_snapshot
        c_ctx = client_context(c_md) if c_md is not None else nullcontext()
        s_ctx = server_context(s_md) if s_md is not None else nullcontext()
        with client_transport_context(tr), peer_context(), c_ctx, s_ctx:
            return await h(self._request)

    def __await__(self) -> Generator[Any, None, Any]:
        return self._execute().__await__()

    async def initial_metadata(self) -> Any:
        return self._initial_md

    async def trailing_metadata(self) -> Any:
        return self._trailing_md

    def cancel(self) -> bool:
        if self._raw_call is not None:
            return bool(self._raw_call.cancel())
        return False


class _UnaryUnaryMultiCallable:
    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer

    def __call__(
        self,
        request: Any,
        *,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> _UnaryUnaryCall:
        return _UnaryUnaryCall(
            self._channel,
            self._method,
            request,
            self._request_serializer,
            self._response_deserializer,
            timeout=timeout,
            metadata=metadata,
            credentials=credentials,
            wait_for_ready=wait_for_ready,
            compression=compression,
        )


class _UnaryStreamCall:
    """Server-streaming gRPC call wrapper supporting async-for and read()."""

    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request: Any,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
        *,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request = request
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer
        self._timeout = timeout
        self._call_metadata = metadata
        self._credentials = credentials
        self._wait_for_ready = wait_for_ready
        self._compression = compression
        self._raw_call: Any = None
        self._done: DoneFunc | None = None
        self._done_called = False
        self._tr: GRPCTransport | None = None
        self._client_md_snapshot: Metadata | None = from_client_context()
        self._server_md_snapshot: Metadata | None = from_server_context()

    def _finish(self, err: BaseException | None) -> None:
        if self._done_called:
            return
        self._done_called = True
        if self._done is not None:
            reply_md = _HeaderReplyMD(self._tr.reply_header) if self._tr is not None else None
            self._done(DoneInfo(err=err, reply_md=reply_md, bytes_sent=True, bytes_received=err is None))

    async def _ensure_started(self) -> Any:
        if self._raw_call is not None:
            return self._raw_call
        await self._channel.start()
        tr = GRPCTransport(
            endpoint=self._channel._endpoint,
            operation=self._method,
            request_header=_seed_header_from_call_md(self._call_metadata),
            node_filters=self._channel._node_filters,
        )
        self._tr = tr

        async def _open(req: Any) -> Any:
            subch, done = self._channel._pick_subchannel(tr.node_filters)
            self._done = done
            out_md = tr.request_header.to_grpc_metadata() or None
            return subch.unary_stream(
                self._method,
                request_serializer=self._request_serializer,
                response_deserializer=self._response_deserializer,
            )(
                req,
                timeout=self._timeout,
                metadata=out_md,
                credentials=self._credentials,
                wait_for_ready=self._wait_for_ready,
                compression=self._compression,
            )

        h = (
            middleware.chain(*self._channel._stream_middlewares)(_open)
            if self._channel._stream_middlewares
            else _open
        )
        c_md = from_client_context() or self._client_md_snapshot
        s_md = from_server_context() or self._server_md_snapshot
        c_ctx = client_context(c_md) if c_md is not None else nullcontext()
        s_ctx = server_context(s_md) if s_md is not None else nullcontext()
        with client_transport_context(tr), peer_context(), c_ctx, s_ctx:
            try:
                self._raw_call = await h(self._request)
            except BaseException as exc:
                self._finish(exc)
                raise
        return self._raw_call

    async def read(self) -> Any:
        call = await self._ensure_started()
        try:
            item = await call.read()
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err
        except BaseException as exc:
            self._finish(exc)
            raise
        if item is grpc.aio.EOF:
            if self._tr is not None:
                _copy_grpc_md_to_header(await call.trailing_metadata(), self._tr.reply_header)
            self._finish(None)
        return item

    def __aiter__(self) -> AsyncIterator[Any]:
        return self

    async def __anext__(self) -> Any:
        item = await self.read()
        if item is grpc.aio.EOF:
            raise StopAsyncIteration
        return item

    async def initial_metadata(self) -> Any:
        call = await self._ensure_started()
        return await call.initial_metadata()

    async def trailing_metadata(self) -> Any:
        call = await self._ensure_started()
        return await call.trailing_metadata()

    def cancel(self) -> bool:
        if self._raw_call is not None:
            return bool(self._raw_call.cancel())
        return False


class _UnaryStreamMultiCallable:
    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer

    def __call__(
        self,
        request: Any,
        *,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> _UnaryStreamCall:
        return _UnaryStreamCall(
            self._channel,
            self._method,
            request,
            self._request_serializer,
            self._response_deserializer,
            timeout=timeout,
            metadata=metadata,
            credentials=credentials,
            wait_for_ready=wait_for_ready,
            compression=compression,
        )


class _StreamUnaryCall:
    """Client-streaming gRPC call supporting both request_iterator and write()/done_writing()."""

    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request_iterator: AsyncIterable[Any] | Iterable[Any] | None,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
        *,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request_iterator = request_iterator
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer
        self._timeout = timeout
        self._call_metadata = metadata
        self._credentials = credentials
        self._wait_for_ready = wait_for_ready
        self._compression = compression
        self._raw_call: Any = None
        self._done: DoneFunc | None = None
        self._done_called = False
        self._tr: GRPCTransport | None = None
        self._client_md_snapshot: Metadata | None = from_client_context()
        self._server_md_snapshot: Metadata | None = from_server_context()

    def _finish(self, err: BaseException | None) -> None:
        if self._done_called:
            return
        self._done_called = True
        if self._done is not None:
            reply_md = _HeaderReplyMD(self._tr.reply_header) if self._tr is not None else None
            self._done(DoneInfo(err=err, reply_md=reply_md, bytes_sent=True, bytes_received=err is None))

    async def _ensure_started(self) -> Any:
        if self._raw_call is not None:
            return self._raw_call
        await self._channel.start()
        tr = GRPCTransport(
            endpoint=self._channel._endpoint,
            operation=self._method,
            request_header=_seed_header_from_call_md(self._call_metadata),
            node_filters=self._channel._node_filters,
        )
        self._tr = tr

        async def _open(req_iter: Any) -> Any:
            subch, done = self._channel._pick_subchannel(tr.node_filters)
            self._done = done
            out_md = tr.request_header.to_grpc_metadata() or None
            return subch.stream_unary(
                self._method,
                request_serializer=self._request_serializer,
                response_deserializer=self._response_deserializer,
            )(
                req_iter,
                timeout=self._timeout,
                metadata=out_md,
                credentials=self._credentials,
                wait_for_ready=self._wait_for_ready,
                compression=self._compression,
            )

        h = (
            middleware.chain(*self._channel._stream_middlewares)(_open)
            if self._channel._stream_middlewares
            else _open
        )
        c_md = from_client_context() or self._client_md_snapshot
        s_md = from_server_context() or self._server_md_snapshot
        c_ctx = client_context(c_md) if c_md is not None else nullcontext()
        s_ctx = server_context(s_md) if s_md is not None else nullcontext()
        with client_transport_context(tr), peer_context(), c_ctx, s_ctx:
            try:
                self._raw_call = await h(self._request_iterator)
            except BaseException as exc:
                self._finish(exc)
                raise
        return self._raw_call

    async def write(self, request: Any) -> None:
        call = await self._ensure_started()
        try:
            await call.write(request)
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err

    async def done_writing(self) -> None:
        call = await self._ensure_started()
        try:
            await call.done_writing()
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err

    async def _await_reply(self) -> Any:
        call = await self._ensure_started()
        try:
            reply = await call
            if self._tr is not None:
                _copy_grpc_md_to_header(await call.initial_metadata(), self._tr.reply_header)
                _copy_grpc_md_to_header(await call.trailing_metadata(), self._tr.reply_header)
            self._finish(None)
            return reply
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err
        except BaseException as exc:
            self._finish(exc)
            raise

    def __await__(self) -> Generator[Any, None, Any]:
        return self._await_reply().__await__()

    async def initial_metadata(self) -> Any:
        call = await self._ensure_started()
        return await call.initial_metadata()

    async def trailing_metadata(self) -> Any:
        call = await self._ensure_started()
        return await call.trailing_metadata()

    def cancel(self) -> bool:
        if self._raw_call is not None:
            return bool(self._raw_call.cancel())
        return False


class _StreamUnaryMultiCallable:
    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer

    def __call__(
        self,
        request_iterator: AsyncIterable[Any] | Iterable[Any] | None = None,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> _StreamUnaryCall:
        return _StreamUnaryCall(
            self._channel,
            self._method,
            request_iterator,
            self._request_serializer,
            self._response_deserializer,
            timeout=timeout,
            metadata=metadata,
            credentials=credentials,
            wait_for_ready=wait_for_ready,
            compression=compression,
        )


class _StreamStreamCall:
    """Bidirectional-streaming gRPC call supporting request_iterator and write()/read()/async-for."""

    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request_iterator: AsyncIterable[Any] | Iterable[Any] | None,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
        *,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request_iterator = request_iterator
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer
        self._timeout = timeout
        self._call_metadata = metadata
        self._credentials = credentials
        self._wait_for_ready = wait_for_ready
        self._compression = compression
        self._raw_call: Any = None
        self._done: DoneFunc | None = None
        self._done_called = False
        self._tr: GRPCTransport | None = None
        self._client_md_snapshot: Metadata | None = from_client_context()
        self._server_md_snapshot: Metadata | None = from_server_context()

    def _finish(self, err: BaseException | None) -> None:
        if self._done_called:
            return
        self._done_called = True
        if self._done is not None:
            reply_md = _HeaderReplyMD(self._tr.reply_header) if self._tr is not None else None
            self._done(DoneInfo(err=err, reply_md=reply_md, bytes_sent=True, bytes_received=err is None))

    async def _ensure_started(self) -> Any:
        if self._raw_call is not None:
            return self._raw_call
        await self._channel.start()
        tr = GRPCTransport(
            endpoint=self._channel._endpoint,
            operation=self._method,
            request_header=_seed_header_from_call_md(self._call_metadata),
            node_filters=self._channel._node_filters,
        )
        self._tr = tr

        async def _open(req_iter: Any) -> Any:
            subch, done = self._channel._pick_subchannel(tr.node_filters)
            self._done = done
            out_md = tr.request_header.to_grpc_metadata() or None
            return subch.stream_stream(
                self._method,
                request_serializer=self._request_serializer,
                response_deserializer=self._response_deserializer,
            )(
                req_iter,
                timeout=self._timeout,
                metadata=out_md,
                credentials=self._credentials,
                wait_for_ready=self._wait_for_ready,
                compression=self._compression,
            )

        h = (
            middleware.chain(*self._channel._stream_middlewares)(_open)
            if self._channel._stream_middlewares
            else _open
        )
        c_md = from_client_context() or self._client_md_snapshot
        s_md = from_server_context() or self._server_md_snapshot
        c_ctx = client_context(c_md) if c_md is not None else nullcontext()
        s_ctx = server_context(s_md) if s_md is not None else nullcontext()
        with client_transport_context(tr), peer_context(), c_ctx, s_ctx:
            try:
                self._raw_call = await h(self._request_iterator)
            except BaseException as exc:
                self._finish(exc)
                raise
        return self._raw_call

    async def write(self, request: Any) -> None:
        call = await self._ensure_started()
        try:
            await call.write(request)
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err

    async def done_writing(self) -> None:
        call = await self._ensure_started()
        try:
            await call.done_writing()
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err

    async def read(self) -> Any:
        call = await self._ensure_started()
        try:
            item = await call.read()
        except grpc.RpcError as rpc_err:
            kerr = errors.from_error(rpc_err)
            assert kerr is not None
            self._finish(kerr)
            raise kerr from rpc_err
        except BaseException as exc:
            self._finish(exc)
            raise
        if item is grpc.aio.EOF:
            if self._tr is not None:
                _copy_grpc_md_to_header(await call.trailing_metadata(), self._tr.reply_header)
            self._finish(None)
        return item

    def __aiter__(self) -> AsyncIterator[Any]:
        return self

    async def __anext__(self) -> Any:
        item = await self.read()
        if item is grpc.aio.EOF:
            raise StopAsyncIteration
        return item

    async def initial_metadata(self) -> Any:
        call = await self._ensure_started()
        return await call.initial_metadata()

    async def trailing_metadata(self) -> Any:
        call = await self._ensure_started()
        return await call.trailing_metadata()

    def cancel(self) -> bool:
        if self._raw_call is not None:
            return bool(self._raw_call.cancel())
        return False


class _StreamStreamMultiCallable:
    def __init__(
        self,
        channel: ClientChannel,
        method: str,
        request_serializer: Callable[[Any], bytes] | None,
        response_deserializer: Callable[[bytes], Any] | None,
    ) -> None:
        self._channel = channel
        self._method = method
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer

    def __call__(
        self,
        request_iterator: AsyncIterable[Any] | Iterable[Any] | None = None,
        timeout: float | None = None,
        metadata: Any = None,
        credentials: Any = None,
        wait_for_ready: bool | None = None,
        compression: Any = None,
    ) -> _StreamStreamCall:
        return _StreamStreamCall(
            self._channel,
            self._method,
            request_iterator,
            self._request_serializer,
            self._response_deserializer,
            timeout=timeout,
            metadata=metadata,
            credentials=credentials,
            wait_for_ready=wait_for_ready,
            compression=compression,
        )


class ClientChannel:
    """Duck-typed grpc.aio.Channel supporting Kratos Middleware, Discovery, and Selector SubChannelPool."""

    def __init__(
        self,
        endpoint: str,
        *,
        timeout: float = 2.0,
        tls_credentials: grpc.ChannelCredentials | None = None,
        middlewares: Sequence[middleware.Middleware] = (),
        stream_middlewares: Sequence[middleware.Middleware] = (),
        discovery: Discovery | None = None,
        selector_builder: selector.Builder | None = None,
        node_filters: Sequence[NodeFilter] = (),
        subset_size: int = 25,
        block: bool = False,
        grpc_options: Sequence[tuple[str, Any]] = (),
        interceptors: Sequence[grpc.aio.ClientInterceptor] = (),
    ) -> None:
        self._endpoint = endpoint
        self._timeout = timeout
        self._tls_credentials = tls_credentials
        self._middlewares = list(middlewares)
        self._stream_middlewares = list(stream_middlewares)
        self._discovery = discovery
        self._node_filters = list(node_filters)
        self._subset_size = subset_size
        self._block = block
        self._grpc_options = list(grpc_options)
        self._interceptors = list(interceptors)

        builder = selector_builder if selector_builder is not None else selector.global_selector()
        self._selector: selector.Selector = builder.build()
        self._resolver: Resolver | None = None
        self._owned_discovery: Any = None
        self._direct_channel: grpc.aio.Channel | None = None
        self._subchannels: dict[str, grpc.aio.Channel] = {}
        self._stale_close_tasks: set[asyncio.Task[None]] = set()
        self._started = False
        self._closed = False

        disc_parsed = parse_discovery_endpoint(endpoint)
        if disc_parsed is not None:
            scheme, service_name = disc_parsed
            self._is_discovery = True
            self._insecure = tls_credentials is None
            if scheme == _SCHEME_DISCOVERY and self._discovery is not None:
                from kratos.contrib.registry.kubernetes import KubeDiscovery

                if isinstance(self._discovery, KubeDiscovery):
                    raise ValueError(
                        "KubeDiscovery uses the 'kubernetes://' scheme "
                        "(e.g. 'kubernetes://service.namespace:port'), not 'discovery:///'"
                    )
            if self._discovery is None:
                if scheme == _SCHEME_KUBERNETES:
                    from kratos.contrib.registry.kubernetes import KubeDiscovery

                    self._owned_discovery = KubeDiscovery()
                    self._discovery = self._owned_discovery
                else:
                    raise ValueError(
                        f"{scheme}:/// endpoint {endpoint!r} requires a discovery instance"
                    )
            self._resolver = Resolver(
                self._discovery,
                service_name,
                _SCHEME_GRPC,
                self._selector,
                insecure=self._insecure,
                subset_size=self._subset_size,
                deduplicate_endpoints=True,
                on_nodes_updated=self._on_nodes_updated,
            )
        else:
            parsed = urlparse(endpoint if "://" in endpoint else f"grpc://{endpoint}")
            self._is_discovery = False
            self._insecure = tls_credentials is None and parsed.scheme != _SCHEME_GRPCS

    def _create_raw_channel(self, target: str) -> grpc.aio.Channel:
        if self._insecure:
            return grpc.aio.insecure_channel(
                target,
                options=self._grpc_options or None,
                interceptors=self._interceptors or None,
            )
        creds = self._tls_credentials if self._tls_credentials is not None else grpc.ssl_channel_credentials()
        return grpc.aio.secure_channel(
            target,
            creds,
            options=self._grpc_options or None,
            interceptors=self._interceptors or None,
        )

    def _on_nodes_updated(self, nodes: list[Node]) -> None:
        active_addrs = {n.address for n in nodes}
        stale = [addr for addr in self._subchannels if addr not in active_addrs]
        for addr in stale:
            ch = self._subchannels.pop(addr)
            try:
                task = asyncio.create_task(ch.close())
                self._stale_close_tasks.add(task)
                task.add_done_callback(self._stale_close_tasks.discard)
            except RuntimeError:
                pass

    def _pick_subchannel(self, call_filters: Sequence[NodeFilter]) -> tuple[grpc.aio.Channel, DoneFunc | None]:
        if not self._is_discovery:
            if self._direct_channel is None:
                raw_target, _ = _strip_grpc_scheme(self._endpoint)
                self._direct_channel = self._create_raw_channel(raw_target)
            return self._direct_channel, None

        try:
            node, done = self._selector.select(node_filters=call_filters)
        except Exception as exc:
            raise errors.service_unavailable("NODE_NOT_FOUND", str(exc)).with_cause(exc) from exc

        subch = self._subchannels.get(node.address)
        if subch is None:
            subch = self._create_raw_channel(node.address)
            self._subchannels[node.address] = subch
        return subch, done

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        if self._resolver is not None:
            await self._resolver.start(block=self._block, timeout=self._timeout)
        elif self._direct_channel is None:
            raw_target, _ = _strip_grpc_scheme(self._endpoint)
            self._direct_channel = self._create_raw_channel(raw_target)

    async def close(self, grace: float | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        if self._resolver is not None:
            await self._resolver.close()
        if self._owned_discovery is not None:
            await self._owned_discovery.close()

        channels_to_close: list[grpc.aio.Channel] = []
        if self._direct_channel is not None:
            channels_to_close.append(self._direct_channel)
            self._direct_channel = None
        if self._subchannels:
            channels_to_close.extend(self._subchannels.values())
            self._subchannels.clear()

        for ch in channels_to_close:
            await ch.close(grace=grace)

        if self._stale_close_tasks:
            await asyncio.gather(*list(self._stale_close_tasks), return_exceptions=True)

    async def channel_ready(self) -> None:
        await self.start()
        if self._direct_channel is not None:
            await self._direct_channel.channel_ready()

    def get_state(self, try_to_connect: bool = False) -> grpc.ChannelConnectivity:
        if self._direct_channel is not None:
            return self._direct_channel.get_state(try_to_connect=try_to_connect)
        if self._subchannels:
            return next(iter(self._subchannels.values())).get_state(try_to_connect=try_to_connect)
        return grpc.ChannelConnectivity.IDLE

    async def __aenter__(self) -> ClientChannel:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    def unary_unary(
        self,
        method: str,
        request_serializer: Callable[[Any], bytes] | None = None,
        response_deserializer: Callable[[bytes], Any] | None = None,
        _registered_method: bool = False,
    ) -> _UnaryUnaryMultiCallable:
        return _UnaryUnaryMultiCallable(self, method, request_serializer, response_deserializer)

    def unary_stream(
        self,
        method: str,
        request_serializer: Callable[[Any], bytes] | None = None,
        response_deserializer: Callable[[bytes], Any] | None = None,
        _registered_method: bool = False,
    ) -> _UnaryStreamMultiCallable:
        return _UnaryStreamMultiCallable(self, method, request_serializer, response_deserializer)

    def stream_unary(
        self,
        method: str,
        request_serializer: Callable[[Any], bytes] | None = None,
        response_deserializer: Callable[[bytes], Any] | None = None,
        _registered_method: bool = False,
    ) -> _StreamUnaryMultiCallable:
        return _StreamUnaryMultiCallable(self, method, request_serializer, response_deserializer)

    def stream_stream(
        self,
        method: str,
        request_serializer: Callable[[Any], bytes] | None = None,
        response_deserializer: Callable[[bytes], Any] | None = None,
        _registered_method: bool = False,
    ) -> _StreamStreamMultiCallable:
        return _StreamStreamMultiCallable(self, method, request_serializer, response_deserializer)


async def new_client(
    endpoint: str,
    *,
    timeout: float = 2.0,
    tls_credentials: grpc.ChannelCredentials | None = None,
    middlewares: Sequence[middleware.Middleware] = (),
    stream_middlewares: Sequence[middleware.Middleware] = (),
    discovery: Discovery | None = None,
    selector_builder: selector.Builder | None = None,
    node_filters: Sequence[NodeFilter] = (),
    subset_size: int = 25,
    block: bool = False,
    grpc_options: Sequence[tuple[str, Any]] = (),
    interceptors: Sequence[grpc.aio.ClientInterceptor] = (),
) -> ClientChannel:
    """Create and start an async Kratos gRPC ClientChannel."""
    ch = ClientChannel(
        endpoint,
        timeout=timeout,
        tls_credentials=tls_credentials,
        middlewares=middlewares,
        stream_middlewares=stream_middlewares,
        discovery=discovery,
        selector_builder=selector_builder,
        node_filters=node_filters,
        subset_size=subset_size,
        block=block,
        grpc_options=grpc_options,
        interceptors=interceptors,
    )
    await ch.start()
    return ch


__all__ = ["ClientChannel", "new_client"]
