"""Binary Protobuf codec matching go-kratos/encoding/proto."""

from __future__ import annotations

from typing import Any

from google.protobuf.message import Message as ProtoMessage

NAME = "proto"


class ProtoCodec:
    """Binary protobuf serialization codec."""

    def __init__(self, codec_name: str = NAME) -> None:
        self._name = codec_name

    @property
    def name(self) -> str:
        return self._name

    def marshal(self, v: Any) -> bytes:
        if not isinstance(v, ProtoMessage):
            raise TypeError(f"failed to marshal proto, message is {type(v)!r}, want google.protobuf.message.Message")
        return v.SerializeToString()

    def unmarshal(self, data: bytes, target: Any) -> ProtoMessage:
        if isinstance(target, ProtoMessage):
            msg = target
        elif isinstance(target, type) and issubclass(target, ProtoMessage):
            msg = target()
        else:
            raise TypeError(f"failed to unmarshal proto, target is {type(target)!r}, want google.protobuf.message.Message")
        if data:
            msg.ParseFromString(data)
        return msg


__all__ = ["NAME", "ProtoCodec"]
