"""JSON codec supporting both protobuf messages and plain Python objects."""

from __future__ import annotations

import dataclasses
import json
from typing import Any

from google.protobuf import json_format
from google.protobuf.message import Message as ProtoMessage

NAME = "json"


def _is_proto_target(target: Any) -> bool:
    return isinstance(target, ProtoMessage) or (isinstance(target, type) and issubclass(target, ProtoMessage))


class JSONCodec:
    """JSON codec compatible with go-kratos/encoding/json."""

    @property
    def name(self) -> str:
        return NAME

    def marshal(self, v: Any) -> bytes:
        if isinstance(v, ProtoMessage):
            return json_format.MessageToJson(
                v,
                always_print_fields_with_no_presence=True,
                preserving_proto_field_name=False,
            ).encode("utf-8")
        if dataclasses.is_dataclass(v) and not isinstance(v, type):
            v = dataclasses.asdict(v)
        return json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    def unmarshal(self, data: bytes, target: Any) -> Any:
        if _is_proto_target(target):
            msg = target() if isinstance(target, type) else target
            if not data:
                return msg
            json_format.Parse(data.decode("utf-8"), msg, ignore_unknown_fields=True)
            return msg

        if not data:
            if target is None:
                return None
            if isinstance(target, type):
                return target()
            return target

        parsed = json.loads(data.decode("utf-8"))
        if target is None or target is Any or target is object:
            return parsed
        if isinstance(target, dict) and isinstance(parsed, dict):
            target.clear()
            target.update(parsed)
            return target
        if isinstance(target, type) and dataclasses.is_dataclass(target) and isinstance(parsed, dict):
            return target(**parsed)
        if target is dict and isinstance(parsed, dict):
            return parsed
        if target is list and isinstance(parsed, list):
            return parsed
        return parsed


__all__ = ["NAME", "JSONCodec"]
