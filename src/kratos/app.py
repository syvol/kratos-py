"""Application lifecycle manager matching go-kratos/app.go + options.go."""

from __future__ import annotations

import asyncio
import inspect
import logging
import signal
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Protocol, runtime_checkable

from kratos import registry, transport

_logger = logging.getLogger("kratos.app")

LifecycleHook = Callable[[], Awaitable[None] | None]


@runtime_checkable
class AppInfo(Protocol):
    """Application metadata accessible from contextvars."""

    @property
    def id(self) -> str: ...

    @property
    def name(self) -> str: ...

    @property
    def version(self) -> str: ...

    @property
    def metadata(self) -> dict[str, str]: ...

    @property
    def endpoint(self) -> list[str]: ...


_app_var: ContextVar[AppInfo | None] = ContextVar("kratos_app_info", default=None)


def from_app_context() -> AppInfo | None:
    """Return the active AppInfo from the current async context, if any."""
    return _app_var.get()


@contextmanager
def app_context(app: AppInfo) -> Iterator[AppInfo]:
    """Bind AppInfo to the current async context."""
    token = _app_var.set(app)
    try:
        yield app
    finally:
        _app_var.reset(token)


async def _run_hook(hook: LifecycleHook) -> None:
    res = hook()
    if inspect.isawaitable(res):
        await res


class App:
    """Application component lifecycle manager coordinating servers, registrar, signals, and hooks."""

    def __init__(
        self,
        *,
        id: str | None = None,
        name: str = "",
        version: str = "",
        metadata: Mapping[str, str] | None = None,
        endpoints: Sequence[str] = (),
        servers: Sequence[transport.Server] = (),
        registrar: registry.Registrar | None = None,
        registrar_timeout: float = 10.0,
        stop_timeout: float = 5.0,
        signals: Sequence[signal.Signals] = (signal.SIGINT, signal.SIGTERM),
        before_start: Sequence[LifecycleHook] = (),
        after_start: Sequence[LifecycleHook] = (),
        before_stop: Sequence[LifecycleHook] = (),
        after_stop: Sequence[LifecycleHook] = (),
    ) -> None:
        self._id = id if id is not None else str(uuid.uuid4())
        self._name = name
        self._version = version
        self._metadata = dict(metadata) if metadata else {}
        self._explicit_endpoints = list(endpoints)
        self._servers: list[transport.Server] = list(servers)
        self._registrar = registrar
        self._registrar_timeout = registrar_timeout
        self._stop_timeout = stop_timeout
        self._signals = tuple(signals)
        self._before_start = list(before_start)
        self._after_start = list(after_start)
        self._before_stop = list(before_stop)
        self._after_stop = list(after_stop)

        self._instance: registry.ServiceInstance | None = None
        self._registered = False
        self._stopping = False
        self._stop_event = asyncio.Event()
        self._started_event = asyncio.Event()

    @property
    def id(self) -> str:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def version(self) -> str:
        return self._version

    @property
    def metadata(self) -> dict[str, str]:
        return self._metadata

    @property
    def endpoint(self) -> list[str]:
        if self._instance is not None:
            return list(self._instance.endpoints)
        return list(self._explicit_endpoints)

    async def _build_instance(self) -> registry.ServiceInstance:
        endpoints = list(self._explicit_endpoints)
        if not endpoints:
            for srv in self._servers:
                ep_fn = getattr(srv, "endpoint", None)
                if callable(ep_fn):
                    ep = ep_fn()
                    if inspect.isawaitable(ep):
                        ep = await ep
                    if ep:
                        endpoints.append(str(ep))
        return registry.ServiceInstance(
            id=self._id,
            name=self._name,
            version=self._version,
            metadata=dict(self._metadata),
            endpoints=endpoints,
        )

    async def wait_started(self) -> None:
        """Await until all servers are started, registered, and after_start hooks have completed."""
        await self._started_event.wait()

    async def run(self) -> None:
        """Start all servers, register service instance, wait for stop/signal, and shut down gracefully."""
        self._stopping = False
        self._stop_event.clear()
        self._started_event.clear()

        instance = await self._build_instance()
        self._instance = instance

        loop = asyncio.get_running_loop()
        installed_signals: list[signal.Signals] = []
        server_tasks: list[asyncio.Task[None]] = []
        server_error: BaseException | None = None

        with app_context(self):
            for hook in self._before_start:
                await _run_hook(hook)

            for srv in self._servers:
                server_tasks.append(asyncio.create_task(srv.start()))

            # Wait until every server reports ready (if wait_started is supported)
            for srv, task in zip(self._servers, server_tasks):
                wait_fn = getattr(srv, "wait_started", None)
                if callable(wait_fn):
                    wait_task = asyncio.create_task(wait_fn())
                    done, _ = await asyncio.wait(
                        {wait_task, task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if not wait_task.done():
                        wait_task.cancel()
                        try:
                            await wait_task
                        except asyncio.CancelledError:
                            pass
                    if task in done:
                        exc = task.exception()
                        if exc is not None:
                            await self.stop()
                            raise exc

            if self._registrar is not None:
                try:
                    if self._registrar_timeout > 0:
                        await asyncio.wait_for(
                            self._registrar.register(instance),
                            timeout=self._registrar_timeout,
                        )
                    else:
                        await self._registrar.register(instance)
                    self._registered = True
                except Exception:
                    await self.stop()
                    raise

            for hook in self._after_start:
                try:
                    await _run_hook(hook)
                except Exception:
                    await self.stop()
                    raise

            self._started_event.set()

            for sig in self._signals:
                try:
                    loop.add_signal_handler(sig, lambda: asyncio.create_task(self.stop()))
                    installed_signals.append(sig)
                except (NotImplementedError, RuntimeError, ValueError):
                    pass

            try:
                stop_wait = asyncio.create_task(self._stop_event.wait())
                wait_set: set[asyncio.Task[Any]] = {stop_wait, *server_tasks}
                done, _ = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)

                if not stop_wait.done():
                    stop_wait.cancel()
                    try:
                        await stop_wait
                    except asyncio.CancelledError:
                        pass

                # If a server task terminated unexpectedly before stop(), capture its error and stop everything
                for t in done:
                    if t is stop_wait:
                        continue
                    if not t.cancelled():
                        exc = t.exception()
                        if exc is not None:
                            server_error = exc
                if not self._stopping:
                    await self.stop()

                if server_tasks:
                    results = await asyncio.gather(*server_tasks, return_exceptions=True)
                    if server_error is None:
                        for res in results:
                            if isinstance(res, BaseException) and not isinstance(res, asyncio.CancelledError):
                                server_error = res
                                break
            finally:
                for sig in installed_signals:
                    try:
                        loop.remove_signal_handler(sig)
                    except (NotImplementedError, RuntimeError, ValueError):
                        pass

            for hook in self._after_stop:
                await _run_hook(hook)

        if server_error is not None:
            raise server_error

    async def stop(self) -> None:
        """Gracefully deregister and stop all servers (idempotent)."""
        if self._stopping:
            return
        self._stopping = True

        with app_context(self):
            for hook in self._before_stop:
                try:
                    await _run_hook(hook)
                except Exception as exc:
                    _logger.error("before_stop hook failed: %s", exc)

            if self._registrar is not None and self._registered and self._instance is not None:
                self._registered = False
                try:
                    if self._registrar_timeout > 0:
                        await asyncio.wait_for(
                            self._registrar.deregister(self._instance),
                            timeout=self._registrar_timeout,
                        )
                    else:
                        await self._registrar.deregister(self._instance)
                except Exception as exc:
                    _logger.error("registrar deregister failed: %s", exc)

            async def _stop_one(srv: transport.Server) -> None:
                try:
                    if self._stop_timeout > 0:
                        await asyncio.wait_for(srv.stop(), timeout=self._stop_timeout)
                    else:
                        await srv.stop()
                except Exception as exc:
                    _logger.error("server stop failed: %s", exc)

            if self._servers:
                await asyncio.gather(*(_stop_one(srv) for srv in self._servers))

        self._stop_event.set()


__all__ = [
    "LifecycleHook",
    "AppInfo",
    "from_app_context",
    "app_context",
    "App",
]
