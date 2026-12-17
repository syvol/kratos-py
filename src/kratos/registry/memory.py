"""In-memory Discovery/Registrar implementation for testing and custom static wiring."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping

from kratos.registry.base import ServiceInstance


class _MemoryWatcher:
    def __init__(
        self,
        discovery: MemoryDiscovery,
        service_name: str,
        initial: list[ServiceInstance],
    ) -> None:
        self._discovery = discovery
        self._service_name = service_name
        self._queue: asyncio.Queue[list[ServiceInstance] | None] = asyncio.Queue()
        self._stopped = False
        if initial:
            self._queue.put_nowait(list(initial))

    def push(self, instances: list[ServiceInstance]) -> None:
        if not self._stopped:
            self._queue.put_nowait(list(instances))

    async def next(self) -> list[ServiceInstance]:
        if self._stopped:
            raise asyncio.CancelledError("watcher stopped")
        item = await self._queue.get()
        if item is None or self._stopped:
            raise asyncio.CancelledError("watcher stopped")
        return item

    async def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self._discovery._remove_watcher(self._service_name, self)
        self._queue.put_nowait(None)


class MemoryDiscovery:
    """In-memory Discovery + Registrar supporting live Watcher push notifications."""

    def __init__(
        self,
        services: Mapping[str, Iterable[ServiceInstance]] | None = None,
    ) -> None:
        self._services: dict[str, list[ServiceInstance]] = {}
        self._watchers: dict[str, set[_MemoryWatcher]] = {}
        if services:
            for name, instances in services.items():
                self._services[name] = list(instances)

    async def get_service(self, service_name: str) -> list[ServiceInstance]:
        return list(self._services.get(service_name, ()))

    async def watch(self, service_name: str) -> _MemoryWatcher:
        current = list(self._services.get(service_name, ()))
        watcher = _MemoryWatcher(self, service_name, current)
        self._watchers.setdefault(service_name, set()).add(watcher)
        return watcher

    def set_service(self, service_name: str, instances: Iterable[ServiceInstance]) -> None:
        """Replace all instances for service_name and notify active watchers."""
        new_list = list(instances)
        self._services[service_name] = new_list
        for watcher in list(self._watchers.get(service_name, ())):
            watcher.push(new_list)

    async def register(self, service: ServiceInstance) -> None:
        current = [ins for ins in self._services.get(service.name, ()) if ins.id != service.id]
        current.append(service)
        self.set_service(service.name, current)

    async def deregister(self, service: ServiceInstance) -> None:
        current = [ins for ins in self._services.get(service.name, ()) if ins.id != service.id]
        self.set_service(service.name, current)

    def _remove_watcher(self, service_name: str, watcher: _MemoryWatcher) -> None:
        watchers = self._watchers.get(service_name)
        if watchers is not None:
            watchers.discard(watcher)


__all__ = ["MemoryDiscovery"]
