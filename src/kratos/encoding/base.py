"""Codec registry and content-subtype helpers matching go-kratos/encoding."""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Codec(Protocol):
    """Defines the interface Kratos uses to encode and decode messages."""

    @property
    def name(self) -> str:
        """Content subtype name (e.g. 'json', 'protojson', 'proto', 'form')."""
        ...

    def marshal(self, v: Any) -> bytes:
        """Encode v to wire bytes."""
        ...

    def unmarshal(self, data: bytes, target: Any) -> Any:
        """Decode wire bytes into target (class or instance) and return the decoded object."""
        ...


_registered_codecs: dict[str, Codec] = {}


def register_codec(codec: Codec) -> None:
    """Register a Codec by its lowercase name."""
    if codec is None:
        raise ValueError("cannot register a None Codec")
    if not codec.name:
        raise ValueError("cannot register Codec with empty name")
    _registered_codecs[codec.name.lower()] = codec


def get_codec(content_subtype_name: str) -> Codec | None:
    """Lookup a registered Codec by content subtype (case-insensitive)."""
    if not content_subtype_name:
        return None
    return _registered_codecs.get(content_subtype_name.lower())


def content_subtype(content_type: str) -> str:
    """Extract the content-subtype from a Content-Type header (RFC 7231).

    Example:
        'application/protojson; charset=utf-8' -> 'protojson'
    """
    ct = content_type.strip().lower()
    left = ct.find("/")
    if left == -1:
        return ""
    right = ct.find(";")
    if right == -1:
        right = len(ct)
    if right < left:
        return ""
    return ct[left + 1 : right].strip()


__all__ = [
    "Codec",
    "register_codec",
    "get_codec",
    "content_subtype",
]
