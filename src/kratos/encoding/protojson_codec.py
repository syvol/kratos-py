"""ProtoJSON codec matching go-kratos/encoding/protojson."""

from __future__ import annotations

from typing import Any

from google.protobuf import json_format
from google.protobuf.message import Message as ProtoMessage

NAME = "protojson"


def _instantiate_proto(target: Any) -> ProtoMessage:
    if isinstance(target, ProtoMessage):
        return target
    if isinstance(target, type) and issubclass(target, ProtoMessage):
        return target()
    raise TypeError(f"failed to unmarshal protojson, target is {type(target)!r}, want google.protobuf.message.Message")


class ProtoJSONCodec:
    """Protobuf canonical JSON codec with EmitUnpopulated=True and DiscardUnknown=True."""

    def __init__(
        self,
        *,
        always_print_fields_with_no_presence: bool = True,
        ignore_unknown_fields: bool = True,
        preserving_proto_field_name: bool = False,
    ) -> None:
        self.always_print_fields_with_no_presence = always_print_fields_with_no_presence
        self.ignore_unknown_fields = ignore_unknown_fields
        self.preserving_proto_field_name = preserving_proto_field_name

    @property
    def name(self) -> str:
        return NAME

    def marshal(self, v: Any) -> bytes:
        if not isinstance(v, ProtoMessage):
            raise TypeError(f"failed to marshal protojson, message is {type(v)!r}, want google.protobuf.message.Message")
        text = json_format.MessageToJson(
            v,
            always_print_fields_with_no_presence=self.always_print_fields_with_no_presence,
            preserving_proto_field_name=self.preserving_proto_field_name,
        )
        return text.encode("utf-8")

    def unmarshal(self, data: bytes, target: Any) -> ProtoMessage:
        msg = _instantiate_proto(target)
        if not data:
            return msg
        json_format.Parse(
            data.decode("utf-8"),
            msg,
            ignore_unknown_fields=self.ignore_unknown_fields,
        )
        return msg


__all__ = ["NAME", "ProtoJSONCodec"]
