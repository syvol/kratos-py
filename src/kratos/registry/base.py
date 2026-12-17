"""Service discovery and registration protocols matching go-kratos/registry."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable


@dataclass
class ServiceInstance:
    """An instance of a service in a discovery system."""

    id: str
    name: str
    version: str = ""
    metadata: dict[str, str] = field(default_factory=dict)
    endpoints: list[str] = field(default_factory=list)

    def __str__(self) -> str:
        return f"{self.name}-{self.id}"

    def equal(self, other: object) -> bool:
        if not isinstance(other, ServiceInstance):
            return False
        return (
            self.id == other.id
            and self.name == other.name
            and self.version == other.version
            and self.metadata == other.metadata
            and sorted(self.endpoints) == sorted(other.endpoints)
        )


@runtime_checkable
class Watcher(Protocol):
    """Service discovery watcher."""

    async def next(self) -> list[ServiceInstance]:
        """Return instances on first non-empty watch or whenever service instances change."""
        ...

    async def stop(self) -> None:
        """Close the watcher and unblock any pending next() call."""
        ...


@runtime_checkable
class Discovery(Protocol):
    """Service discovery interface."""

    async def get_service(self, service_name: str) -> list[ServiceInstance]:
        """Return currently known service instances for service_name."""
        ...

    async def watch(self, service_name: str) -> Watcher:
        """Create a Watcher for service_name."""
        ...


@runtime_checkable
class Registrar(Protocol):
    """Service registration interface."""

    async def register(self, service: ServiceInstance) -> None:
        ...

    async def deregister(self, service: ServiceInstance) -> None:
        ...


__all__ = [
    "ServiceInstance",
    "Watcher",
    "Discovery",
    "Registrar",
]
