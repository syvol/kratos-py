"""Form/URL query encoder, decoder, and codec matching go-kratos/encoding/form."""

from __future__ import annotations

import base64
import dataclasses
import re
import urllib.parse
from collections.abc import Mapping, Sequence
from typing import Any

from google.protobuf import json_format
from google.protobuf.descriptor import Descriptor, FieldDescriptor
from google.protobuf.message import Message as ProtoMessage

NAME = "x-www-form-urlencoded"
FORM_NAME = "form"

_NULL_STR = "null"
_TIMESTAMP_FULL_NAME = "google.protobuf.Timestamp"
_DURATION_FULL_NAME = "google.protobuf.Duration"
_BYTES_VALUE_FULL_NAME = "google.protobuf.BytesValue"
_FIELD_MASK_FULL_NAME = "google.protobuf.FieldMask"
_STRUCT_FULL_NAME = "google.protobuf.Struct"
_VALUE_FULL_NAME = "google.protobuf.Value"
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

_DURATION_TOKEN_RE = re.compile(r"(\d+(?:\.\d+)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)")
_DURATION_UNIT_NS: dict[str, int] = {
    "ns": 1,
    "us": 1_000,
    "µs": 1_000,
    "μs": 1_000,
    "ms": 1_000_000,
    "s": 1_000_000_000,
    "m": 60_000_000_000,
    "h": 3_600_000_000_000,
}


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


def json_snake_case(s: str) -> str:
    """Convert camelCase identifier to snake_case matching protobuf JSON spec."""
    out: list[str] = []
    for ch in s:
        if "A" <= ch <= "Z":
            out.append("_")
            out.append(ch.lower())
        else:
            out.append(ch)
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


# ---------- Server-side query/path decoding (port of proto_decode.go) ----------


def _parse_bool(value: str) -> bool:
    low = value.strip().lower()
    if low in ("true", "1", "t"):
        return True
    if low in ("false", "0", "f"):
        return False
    raise ValueError(f"invalid bool value: {value!r}")


def _decode_base64(value: str) -> bytes:
    padded = value + "=" * (-len(value) % 4)
    try:
        return base64.b64decode(padded, validate=True)
    except Exception:
        pass
    try:
        return base64.urlsafe_b64decode(padded)
    except Exception as exc:
        raise ValueError(f"invalid base64 value: {value!r}") from exc


def _parse_duration_seconds_nanos(value: str) -> tuple[int, int]:
    s = value.strip()
    if not s:
        raise ValueError("empty duration")
    sign = 1
    if s[0] == "-":
        sign = -1
        s = s[1:]
    elif s[0] == "+":
        s = s[1:]
    if s == "0":
        return 0, 0

    pos = 0
    total_ns = 0
    for match in _DURATION_TOKEN_RE.finditer(s):
        if match.start() != pos:
            raise ValueError(f"invalid duration: {value!r}")
        num = float(match.group(1))
        unit = match.group(2)
        total_ns += round(num * _DURATION_UNIT_NS[unit])
        pos = match.end()
    if pos != len(s) or pos == 0:
        raise ValueError(f"invalid duration: {value!r}")

    secs, rem_ns = divmod(total_ns, 1_000_000_000)
    return sign * secs, sign * rem_ns


def _parse_url_query_map_key(segment: str) -> tuple[str, str] | None:
    start = segment.find("[")
    end = segment.rfind("]")
    if start == -1 or end == -1 or end <= start:
        return None
    return segment[:start], segment[start + 1 : end]


def _lookup_field(desc: Descriptor, name: str) -> FieldDescriptor | None:
    fd = desc.fields_by_name.get(name)
    if fd is not None:
        return fd
    fd = desc.fields_by_camelcase_name.get(name)
    if fd is not None:
        return fd
    for f in desc.fields:
        if f.json_name == name:
            return f
    if len(name) > 2 and name.endswith("[]"):
        return _lookup_field(desc, name[:-2])
    parsed_map = _parse_url_query_map_key(name)
    if parsed_map is not None:
        return _lookup_field(desc, parsed_map[0])
    return None


def _parse_scalar(fd: FieldDescriptor, value: str) -> Any:
    ftype = fd.type
    if ftype == FieldDescriptor.TYPE_BOOL:
        return _parse_bool(value)
    if ftype == FieldDescriptor.TYPE_ENUM:
        enum_type = fd.enum_type
        if enum_type is not None:
            ev = enum_type.values_by_name.get(value)
            if ev is not None:
                return ev.number
            try:
                num = int(value)
            except ValueError as exc:
                raise ValueError(f"{value!r} is not a valid enum value for {enum_type.full_name}") from exc
            if num in enum_type.values_by_number:
                return num
            raise ValueError(f"{value!r} is not a valid enum value for {enum_type.full_name}")
        return int(value)
    if ftype in (
        FieldDescriptor.TYPE_INT32,
        FieldDescriptor.TYPE_SINT32,
        FieldDescriptor.TYPE_SFIXED32,
        FieldDescriptor.TYPE_INT64,
        FieldDescriptor.TYPE_SINT64,
        FieldDescriptor.TYPE_SFIXED64,
        FieldDescriptor.TYPE_UINT32,
        FieldDescriptor.TYPE_FIXED32,
        FieldDescriptor.TYPE_UINT64,
        FieldDescriptor.TYPE_FIXED64,
    ):
        return int(value)
    if ftype in (FieldDescriptor.TYPE_FLOAT, FieldDescriptor.TYPE_DOUBLE):
        return float(value)
    if ftype == FieldDescriptor.TYPE_STRING:
        return value
    if ftype == FieldDescriptor.TYPE_BYTES:
        return _decode_base64(value)
    raise ValueError(f"unsupported scalar field type: {ftype}")


def _populate_well_known_message(sub_msg: Any, full_name: str, value: str) -> bool:
    if full_name == _TIMESTAMP_FULL_NAME:
        if value == _NULL_STR:
            return True
        sub_msg.FromJsonString(value)
        return True
    if full_name == _DURATION_FULL_NAME:
        if value == _NULL_STR:
            return True
        secs, nanos = _parse_duration_seconds_nanos(value)
        sub_msg.seconds = secs
        sub_msg.nanos = nanos
        return True
    if full_name == _BYTES_VALUE_FULL_NAME:
        sub_msg.value = _decode_base64(value)
        return True
    if full_name == "google.protobuf.BoolValue":
        sub_msg.value = _parse_bool(value)
        return True
    if full_name in ("google.protobuf.DoubleValue", "google.protobuf.FloatValue"):
        sub_msg.value = float(value)
        return True
    if full_name in (
        "google.protobuf.Int64Value",
        "google.protobuf.Int32Value",
        "google.protobuf.UInt64Value",
        "google.protobuf.UInt32Value",
    ):
        sub_msg.value = int(value)
        return True
    if full_name == "google.protobuf.StringValue":
        sub_msg.value = value
        return True
    if full_name == _FIELD_MASK_FULL_NAME:
        del sub_msg.paths[:]
        if value:
            sub_msg.paths.extend(json_snake_case(p) for p in value.split(",") if p)
        return True
    if full_name in (_STRUCT_FULL_NAME, _VALUE_FULL_NAME):
        json_format.Parse(value, sub_msg)
        return True
    return False


def _populate_map(
    cur_msg: ProtoMessage,
    fd: FieldDescriptor,
    key_str: str,
    val_str: str,
) -> None:
    assert fd.message_type is not None
    key_fd = fd.message_type.fields_by_name["key"]
    val_fd = fd.message_type.fields_by_name["value"]
    parsed_key = _parse_scalar(key_fd, key_str)
    mp = getattr(cur_msg, fd.name)
    if val_fd.type in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP):
        assert val_fd.message_type is not None
        sub = mp[parsed_key]
        if not _populate_well_known_message(sub, val_fd.message_type.full_name, val_str):
            raise ValueError(f"unsupported map value message type: {val_fd.message_type.full_name!r}")
    else:
        mp[parsed_key] = _parse_scalar(val_fd, val_str)


def _populate_field_values(msg: ProtoMessage, field_path: list[str], values: list[str]) -> None:
    if not field_path or not values:
        return

    cur_msg: Any = msg
    fd: FieldDescriptor | None = None

    for idx, part in enumerate(field_path):
        fd = _lookup_field(cur_msg.DESCRIPTOR, part)
        if fd is None:
            # Silently ignore unexpected query keys matching go-kratos proto_decode.go
            return

        if _is_map_field(fd):
            parsed_map = _parse_url_query_map_key(part)
            if parsed_map is not None:
                map_key = parsed_map[1]
            elif idx + 1 < len(field_path):
                map_key = ".".join(field_path[idx + 1 :])
            else:
                raise ValueError(f"invalid formatting for map key: {'.'.join(field_path)!r}")
            _populate_map(cur_msg, fd, map_key, values[-1])
            return

        if idx == len(field_path) - 1:
            break

        if fd.type not in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP) or _is_repeated_field(fd):
            raise ValueError(f"invalid path: {part!r} is not a singular message")
        cur_msg = getattr(cur_msg, fd.name)

    assert fd is not None
    if _is_repeated_field(fd):
        container = getattr(cur_msg, fd.name)
        for v in values:
            if fd.type in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP):
                assert fd.message_type is not None
                item_msg = container.add()
                if not _populate_well_known_message(item_msg, fd.message_type.full_name, v):
                    raise ValueError(f"unsupported repeated message type: {fd.message_type.full_name!r}")
            else:
                container.append(_parse_scalar(fd, v))
        return

    if len(values) > 1:
        raise ValueError(f"too many values for field {fd.name!r}: {', '.join(values)}")

    raw_val = values[0]
    if raw_val == "":
        return

    if fd.type in (FieldDescriptor.TYPE_MESSAGE, FieldDescriptor.TYPE_GROUP):
        assert fd.message_type is not None
        sub_msg = getattr(cur_msg, fd.name)
        if not _populate_well_known_message(sub_msg, fd.message_type.full_name, raw_val):
            raise ValueError(f"unsupported message type: {fd.message_type.full_name!r}")
        return

    setattr(cur_msg, fd.name, _parse_scalar(fd, raw_val))


def decode_values(target: Any, values: Mapping[str, Sequence[str] | str]) -> Any:
    """Decode URL query/path values into a protobuf message (class or instance) or dict."""
    if isinstance(target, type) and issubclass(target, ProtoMessage):
        msg = target()
    elif isinstance(target, ProtoMessage):
        msg = target
    elif isinstance(target, dict) or target is dict:
        out = target if isinstance(target, dict) else {}
        for k, v in values.items():
            if isinstance(v, str):
                out[k] = v
            elif len(v) == 1:
                out[k] = v[0]
            else:
                out[k] = list(v)
        return out
    else:
        raise TypeError(f"unsupported target for form.decode_values: {type(target)!r}")

    for raw_key, raw_vals in values.items():
        val_list = [raw_vals] if isinstance(raw_vals, str) else list(raw_vals)
        if not val_list:
            continue
        _populate_field_values(msg, raw_key.split("."), val_list)
    return msg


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
        if isinstance(target, ProtoMessage) or (isinstance(target, type) and issubclass(target, ProtoMessage)):
            return decode_values(target, parsed)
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
    "decode_values",
    "encode_field_mask",
    "json_camel_case",
    "json_snake_case",
]
