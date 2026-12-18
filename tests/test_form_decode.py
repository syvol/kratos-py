"""Tests for server-side kratos.encoding.form_codec.decode_values."""

from __future__ import annotations

from typing import Any

import pytest
from google.protobuf import duration_pb2, field_mask_pb2, timestamp_pb2, wrappers_pb2

from kratos import encoding


def test_form_encode_decode_round_trip(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]

    src = pb2.GetItemRequest(
        id="item-77",
        filter=pb2.ItemFilter(category="tech", min_price=99),
        tags=["kratos", "python"],
        labels={"env": "staging", "region": "cn"},
        kind=pb2.ITEM_KIND_MUSIC,
        include_deleted=True,
        token=b"\x01\x02\xfe\xff",
        since=timestamp_pb2.Timestamp(seconds=1700000000, nanos=250000000),
        ttl=duration_pb2.Duration(seconds=5, nanos=500000000),
        limit=wrappers_pb2.Int32Value(value=50),
        raw_sig=wrappers_pb2.BytesValue(value=b"hello-sig"),
        read_mask=field_mask_pb2.FieldMask(paths=["item_name", "item_kind"]),
    )

    encoded = encoding.encode_values(src)
    # Add an unknown query key to verify silent ignore
    encoded["unknownExtra"] = ["ignored"]

    dst = encoding.decode_values(pb2.GetItemRequest, encoded)
    assert dst.id == "item-77"
    assert dst.filter.category == "tech"
    assert dst.filter.min_price == 99
    assert list(dst.tags) == ["kratos", "python"]
    assert dict(dst.labels) == {"env": "staging", "region": "cn"}
    assert dst.kind == pb2.ITEM_KIND_MUSIC
    assert dst.include_deleted is True
    assert dst.token == b"\x01\x02\xfe\xff"
    assert dst.since == src.since
    assert dst.ttl == src.ttl
    assert dst.limit.value == 50
    assert dst.raw_sig.value == b"hello-sig"
    assert list(dst.read_mask.paths) == ["item_name", "item_kind"]


def test_form_decode_go_duration_and_enum_number(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    dst = encoding.decode_values(
        pb2.GetItemRequest,
        {
            "id": ["1"],
            "ttl": ["1m30s500ms"],
            "kind": ["1"],
            "filter.min_price": ["42"],
            "tags[]": ["x", "y"],
        },
    )
    assert dst.ttl.seconds == 90
    assert dst.ttl.nanos == 500_000_000
    assert dst.kind == pb2.ITEM_KIND_BOOK
    assert dst.filter.min_price == 42
    assert list(dst.tags) == ["x", "y"]


def test_form_decode_invalid_value_raises(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    with pytest.raises(ValueError):
        encoding.decode_values(pb2.GetItemRequest, {"filter.minPrice": ["not-an-int"]})
    with pytest.raises(ValueError):
        encoding.decode_values(pb2.GetItemRequest, {"includeDeleted": ["maybe"]})
