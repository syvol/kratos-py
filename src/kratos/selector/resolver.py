"""Shared async discovery Resolver used by HTTP and gRPC clients."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable, Sequence

from kratos.registry.base import Discovery, ServiceInstance, Watcher
from kratos.selector.base import Node, Rebalancer, new_node, parse_endpoint
from kratos.selector.subset import subset

_logger = logging.getLogger("kratos.selector.resolver")


class Resolver:
    """Watches a Discovery backend, subsets instances, and updates a Selector."""

    def __init__(
        self,
        discovery: Discovery,
        service_name: str,
        scheme: str,
        rebalancer: Rebalancer,
        *,
        insecure: bool = True,
        subset_size: int = 25,
        deduplicate_endpoints: bool = False,
        on_nodes_updated: Callable[[list[Node]], None] | None = None,
    ) -> None:
        self._discovery = discovery
        self._service_name = service_name
        self._scheme = scheme
        self._rebalancer = rebalancer
        self._insecure = insecure
        self._subset_size = subset_size
        self._deduplicate_endpoints = deduplicate_endpoints
        self._on_nodes_updated = on_nodes_updated
        self._selector_key = str(uuid.uuid4())
        self._watcher: Watcher | None = None
        self._task: asyncio.Task[None] | None = None
        self._closed = False

    async def start(self, *, block: bool = False, timeout: float | None = None) -> None:
        """Start watching the discovery backend."""
        if self._watcher is not None:
            return
        self._closed = False
        self._watcher = await self._discovery.watch(self._service_name)

        if block:
            await self._wait_initial(timeout=timeout)

        self._task = asyncio.create_task(self._watch_loop(), name=f"kratos-resolver-{self._service_name}")

    async def _wait_initial(self, *, timeout: float | None) -> None:
        assert self._watcher is not None

        async def _pull_until_non_empty() -> None:
            assert self._watcher is not None
            while True:
                services = await self._watcher.next()
                if self.update(services):
                    return

        try:
            if timeout is not None and timeout > 0:
                await asyncio.wait_for(_pull_until_non_empty(), timeout=timeout)
            else:
                await _pull_until_non_empty()
        except Exception:
            await self.close()
            raise

    async def _watch_loop(self) -> None:
        assert self._watcher is not None
        while not self._closed:
            try:
                services = await self._watcher.next()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                if self._closed:
                    return
                _logger.error(
                    "[%s resolver] watch service %r got unexpected error: %s",
                    self._scheme,
                    self._service_name,
                    exc,
                )
                await asyncio.sleep(1.0)
                continue
            self.update(services)

    def update(self, services: Sequence[ServiceInstance]) -> bool:
        """Filter, subset, and apply discovered ServiceInstances. Returns False if 0 valid nodes."""
        filtered: list[tuple[ServiceInstance, str]] = []
        seen_endpoints: set[str] = set()
        for ins in services:
            addr = parse_endpoint(ins.endpoints, self._scheme, is_secure=not self._insecure)
            if not addr:
                continue
            if self._deduplicate_endpoints:
                if addr in seen_endpoints:
                    continue
                seen_endpoints.add(addr)
            filtered.append((ins, addr))

        instances_only = [ins for ins, _ in filtered]
        if self._subset_size > 0 and len(instances_only) > self._subset_size:
            selected_instances = subset(self._selector_key, instances_only, self._subset_size)
            selected_ids = {str(ins) for ins in selected_instances}
            filtered = [(ins, addr) for ins, addr in filtered if str(ins) in selected_ids]

        nodes: list[Node] = [new_node(self._scheme, addr, ins) for ins, addr in filtered]
        if not nodes:
            _logger.warning(
                "[%s resolver] zero endpoint found for %r, refused to overwrite nodes",
                self._scheme,
                self._service_name,
            )
            return False

        self._rebalancer.apply(nodes)
        if self._on_nodes_updated is not None:
            self._on_nodes_updated(nodes)
        return True

    async def close(self) -> None:
        """Stop watching and clean up background task."""
        self._closed = True
        watcher = self._watcher
        self._watcher = None
        if watcher is not None:
            try:
                await watcher.stop()
            except Exception as exc:
                _logger.error("[%s resolver] failed to stop watcher: %s", self._scheme, exc)

        task = self._task
        self._task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


__all__ = ["Resolver"]
