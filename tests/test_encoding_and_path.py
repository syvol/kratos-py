"""Tests for kratos.encoding codecs and HTTP build_path."""

from __future__ import annotations

import base64
import json
from typing import Any
from urllib.parse import parse_qs, urlsplit

from google.protobuf import duration_pb2, field_mask_pb2, timestamp_pb2, wrappers_pb2

from kratos import encoding
from kratos.transport import http


def test_protojson_emit_unpopulated_and_discard_unknown(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    codec = encoding.get_codec("protojson")
    assert codec is not None

    item = pb2.Item(id="1")
    raw = codec.marshal(item)
    parsed = json.loads(raw.decode("utf-8"))
    # EmitUnpopulated=True: default fields are emitted
    assert parsed["id"] == "1"
    assert "name" in parsed and parsed["name"] == ""
    assert "kind" in parsed and parsed["kind"] == "ITEM_KIND_UNSPECIFIED"

    # DiscardUnknown=True: unknown JSON fields do not raise
    decoded = codec.unmarshal(b'{"id":"2","name":"book","unknownField":123}', pb2.Item)
    assert decoded.id == "2"
    assert decoded.name == "book"

    # Empty data unmarshals cleanly to empty message
    empty = codec.unmarshal(b"", pb2.Item)
    assert empty.id == ""


def test_proto_binary_codec(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    codec = encoding.get_codec("proto")
    assert codec is not None
    src = pb2.Item(id="9", name="kratos", kind=pb2.ITEM_KIND_BOOK)
    data = codec.marshal(src)
    dst = codec.unmarshal(data, pb2.Item)
    assert dst == src


def test_form_encode_and_build_path_all_modes(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]

    ts = timestamp_pb2.Timestamp(seconds=1700000000, nanos=123000000)
    dur = duration_pb2.Duration(seconds=5, nanos=500000000)
    req = pb2.GetItemRequest(
        id="item-42",
        filter=pb2.ItemFilter(category="sci-fi", min_price=10),
        tags=["a", "b"],
        labels={"env": "prod"},
        kind=pb2.ITEM_KIND_BOOK,
        include_deleted=True,
        token=b"\x00\xff",
        since=ts,
        ttl=dur,
        limit=wrappers_pb2.Int32Value(value=25),
        raw_sig=wrappers_pb2.BytesValue(value=b"sig"),
        read_mask=field_mask_pb2.FieldMask(paths=["item_name", "item_kind"]),
    )

    path = http.build_path("/v1/items/{id}", req, query_params=True)
    parts = urlsplit(path)
    assert parts.path == "/v1/items/item-42"
    qs = parse_qs(parts.query)
    assert "id" not in qs
    assert qs["filter.category"] == ["sci-fi"]
    assert qs["filter.minPrice"] == ["10"]
    assert qs["tags"] == ["a", "b"]
    assert qs["labels[env]"] == ["prod"]
    assert qs["kind"] == ["ITEM_KIND_BOOK"]
    assert qs["includeDeleted"] == ["true"]
    assert qs["token"] == [base64.urlsafe_b64encode(b"\x00\xff").decode("ascii")]
    assert qs["since"] == [ts.ToJsonString()]
    assert qs["ttl"] == [dur.ToJsonString()]
    assert qs["limit"] == ["25"]
    assert qs["rawSig"] == [base64.b64encode(b"sig").decode("ascii")]
    assert qs["readMask"] == ["itemName,itemKind"]

    # Mode 2: body="*" -> no query params EXCEPT FieldMask
    create_req = pb2.CreateItemRequest(
        item=pb2.Item(id="1", name="demo"),
        update_mask=field_mask_pb2.FieldMask(paths=["item_name", "created_at"]),
    )
    create_path = http.build_path("/v1/items", create_req, query_params=False)
    assert create_path == "/v1/items?updateMask=itemName,createdAt"

    # Mode 3: named body="item" -> omit item & item.* from query params
    upd_req = pb2.UpdateItemRequest(
        id="99",
        force=True,
        item=pb2.Item(id="99", name="updated"),
    )
    upd_path = http.build_path("/v1/items/{id}", upd_req, query_params=True, omit_fields=("item",))
    assert upd_path == "/v1/items/99?force=true"
