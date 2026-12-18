"""Kratos encoding package with default codec registrations."""

from kratos.encoding.base import Codec, content_subtype, get_codec, register_codec
from kratos.encoding.form_codec import (
    FORM_NAME,
    FormCodec,
    decode_values,
    encode_field_mask,
    encode_values,
    json_camel_case,
    json_snake_case,
)
from kratos.encoding.json_codec import JSONCodec
from kratos.encoding.proto_codec import ProtoCodec
from kratos.encoding.protojson_codec import ProtoJSONCodec

# Auto-register default Kratos codecs
register_codec(JSONCodec())
register_codec(ProtoJSONCodec())
register_codec(ProtoCodec("proto"))
register_codec(ProtoCodec("x-protobuf"))
register_codec(ProtoCodec("protobuf"))
register_codec(FormCodec("x-www-form-urlencoded"))
register_codec(FormCodec(FORM_NAME))

__all__ = [
    "Codec",
    "register_codec",
    "get_codec",
    "content_subtype",
    "JSONCodec",
    "ProtoJSONCodec",
    "ProtoCodec",
    "FormCodec",
    "encode_values",
    "decode_values",
    "encode_field_mask",
    "json_camel_case",
    "json_snake_case",
]
