"""Form/URL query encoder and codec matching go-kratos/encoding/form."""

from __future__ import annotations

import base64
import dataclasses
import urllib.parse
from collections.abc import Mapping
from typing import Any

from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.message import Message as ProtoMessage

NAME = "x-www-form-urlencoded"
FORM_NAME = "form"

_NULL_STR = "null"
_TIMESTAMP_FULL_NAME = "google.protobuf.Timestamp"
_DURATION_FULL_NAME = "google.protobuf.Duration"
_BYTES_VALUE_FULL_NAME = "google.protobuf.BytesValue"
_FIELD_MASK_FULL_NAME = "google.protobuf.FieldMask"
_SCALAR_WRAPPER_FULL_NAMES = frozenset(
    {
        "google.protobuf.DoubleValue",
        "google.protobuf.FloatValue",
        "google.protobuf.Int64Value",
        "google.protobuf.Int32Value",
        "google.protobuf.UInt64Value",
        "google.protobuf.UInt32Value",
        "google.protobuf.BoolValue",
        "google.protobuf.StringValue",
    }
)


def json_camel_case(s: str) -> str:
    """Convert snake_case identifier to protobuf JSON camelCase."""
    out: list[str] = []
    was_underscore = False
    for ch in s:
        if ch != "_":
            if was_underscore and "a" <= ch <= "z":
                ch = ch.upper()
            out.append(ch)
        was_underscore = ch == "_"
    return "".join(out)


def _encode_well_known_message(full_name: str, msg: Any) -> tuple[bool, str]:
    if full_name == _TIMESTAMP_FULL_NAME:
        return True, msg.ToJsonString()
    if full_name == _DURATION_FULL_NAME:
        return True, msg.ToJsonString()
    if full_name == _BYTES_VALUE_FULL_NAME:
        return True, base64.b64encode(msg.value).decode("ascii")
    if full_name in _SCALAR_WRAPPER_FULL_NAMES:
        val = msg.value
        if isinstance(val, bool):
            return True, "true" if val else "false"
        return True, str(val)
    if full_name == _FIELD_MASK_FULL_NAME:
        return True, ",".join(json_camel_case(p) for p in msg.paths)
    return False, ""


def _encode_field_value(fd: FieldDescriptor, val: Any) -> str:
    ftype = fd.type
    if ftype == FieldDescriptor.TYPE_BOOL:
        return "true" if val else "false"
    if ftype == FieldDescriptor.TYPE_ENUM:
        enum_type = fd.enum_type
        if enum_type is not None:
            if enum_type.full_name == "google.protobuf.NullValue":
                return _NULL_STR
            ev = enum_type.values_by_number.get(val)
            if ev is not None:
                return ev.name
        return str(val)
    if ftype == FieldDescriptor.TYPE_BYTES:
        return base64.urlsafe_b64encode(val).decode("ascii")
    if ftype in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP):
        assert fd.message_type is not None
        ok, encoded = _encode_well_known_message(fd.message_type.full_name, val)
        if ok:
            return encoded
        raise ValueError(f"unsupported message type for query value: {fd.message_type.full_name!r}")
    return str(val)


def _is_map_field(fd: FieldDescriptor) -> bool:
    return (
        fd.type == FieldDescriptor.TYPE_MESSAGE
        and fd.message_type is not None
        and fd.message_type.GetOptions().map_entry
    )


def _is_repeated_field(fd: FieldDescriptor) -> bool:
    is_rep = getattr(fd, "is_repeated", None)
    if is_rep is not None:
        return bool(is_rep)
    return getattr(fd, "label", None) == FieldDescriptor.LABEL_REPEATED


def _encode_by_field(values: dict[str, list[str]], path: str, msg: ProtoMessage) -> None:
    for fd, val in msg.ListFields():
        key = fd.json_name or fd.name
        new_path = key if not path else f"{path}.{key}"

        if _is_map_field(fd):
            assert fd.message_type is not None
            if len(val) == 0:
                continue
            key_fd = fd.message_type.fields_by_name["key"]
            val_fd = fd.message_type.fields_by_name["value"]
            for mk, mv in val.items():
                enc_k = _encode_field_value(key_fd, mk)
                enc_v = _encode_field_value(val_fd, mv)
                values[f"{new_path}[{enc_k}]"] = [enc_v]
        elif _is_repeated_field(fd):
            if len(val) == 0:
                continue
            values.setdefault(new_path, []).extend(_encode_field_value(fd, item) for item in val)
        elif fd.type in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP):
            assert fd.message_type is not None
            ok, encoded = _encode_well_known_message(fd.message_type.full_name, val)
            if ok:
                values[new_path] = [encoded]
            else:
                _encode_by_field(values, new_path, val)
        else:
            values[new_path] = [_encode_field_value(fd, val)]


def _encode_mapping(values: dict[str, list[str]], path: str, data: Mapping[str, Any]) -> None:
    for key, val in data.items():
        if val is None:
            continue
        new_path = key if not path else f"{path}.{key}"
        if isinstance(val, Mapping):
            _encode_mapping(values, new_path, val)
        elif isinstance(val, (list, tuple)):
            for item in val:
                if item is not None:
                    values.setdefault(new_path, []).append(
                        "true" if item is True else ("false" if item is False else str(item))
                    )
        elif isinstance(val, bool):
            values[new_path] = ["true" if val else "false"]
        else:
            values[new_path] = [str(val)]


def encode_values(msg: Any) -> dict[str, list[str]]:
    """Encode a protobuf message, dataclass, or mapping into URL query values."""
    if msg is None:
        return {}
    out: dict[str, list[str]] = {}
    if isinstance(msg, ProtoMessage):
        _encode_by_field(out, "", msg)
        return out
    if dataclasses.is_dataclass(msg) and not isinstance(msg, type):
        _encode_mapping(out, "", dataclasses.asdict(msg))
        return out
    if isinstance(msg, Mapping):
        _encode_mapping(out, "", msg)
        return out
    raise TypeError(f"unsupported type for form.encode_values: {type(msg)!r}")


def encode_field_mask(msg: Any) -> str:
    """Return '<fieldMaskJsonName>=<camelPath1>,<camelPath2>' if msg has a populated FieldMask."""
    if not isinstance(msg, ProtoMessage):
        return ""
    for fd, val in msg.ListFields():
        if (
            fd.type == FieldDescriptor.TYPE_MESSAGE
            and fd.message_type is not None
            and fd.message_type.full_name == _FIELD_MASK_FULL_NAME
        ):
            ok, encoded = _encode_well_known_message(_FIELD_MASK_FULL_NAME, val)
            if not ok:
                return ""
            key = fd.json_name or fd.name
            return f"{key}={encoded}"
    return ""


class FormCodec:
    """URL-encoded form codec (application/x-www-form-urlencoded)."""

    def __init__(self, codec_name: str = NAME) -> None:
        self._name = codec_name

    @property
    def name(self) -> str:
        return self._name

    def marshal(self, v: Any) -> bytes:
        values = encode_values(v)
        pairs = [(k, item) for k, items in values.items() for item in items]
        return urllib.parse.urlencode(pairs).encode("utf-8")

    def unmarshal(self, data: bytes, target: Any) -> Any:
        parsed = urllib.parse.parse_qs(data.decode("utf-8"), keep_blank_values=True) if data else {}
        if isinstance(target, dict):
            target.clear()
            for k, v in parsed.items():
                target[k] = v[0] if len(v) == 1 else v
            return target
        return {k: (v[0] if len(v) == 1 else v) for k, v in parsed.items()}


__all__ = [
    "NAME",
    "FORM_NAME",
    "FormCodec",
    "encode_values",
    "encode_field_mask",
    "json_camel_case",
]
