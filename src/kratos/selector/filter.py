"""Built-in NodeFilter factories matching go-kratos/selector/filter."""

from __future__ import annotations

from kratos.selector.base import Node, NodeFilter


def version(target_version: str) -> NodeFilter:
    """Keep only nodes whose version matches target_version."""

    def _filter(nodes: list[Node]) -> list[Node]:
        return [n for n in nodes if n.version == target_version]

    return _filter


def metadata(key: str, value: str) -> NodeFilter:
    """Keep only nodes whose metadata[key] == value."""

    def _filter(nodes: list[Node]) -> list[Node]:
        return [n for n in nodes if n.metadata.get(key) == value]

    return _filter


__all__ = ["version", "metadata"]
