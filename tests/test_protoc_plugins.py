"""Tests for protoc-gen-py-http and protoc-gen-py-errors code generation."""

from __future__ import annotations

import pathlib
from typing import Any

from conftest import compile_test_protos


def test_generated_errors_helpers(generated_protos: dict[str, Any]) -> None:
    err_helpers = generated_protos["err_helpers"]

    e404 = err_helpers.error_user_not_found("user %s missing", "bob")
    assert e404.code == 404
    assert e404.reason == "USER_NOT_FOUND"
    assert e404.message == "user bob missing"
    assert err_helpers.is_user_not_found(e404)
    assert err_helpers.IsUserNotFound(e404)
    assert not err_helpers.is_invalid_token(e404)
    assert not err_helpers.is_user_not_found(None)

    # Enum value inheriting enum-level (errors.default_code) = 500
    e500 = err_helpers.error_internal_db("db down")
    assert e500.code == 500
    assert e500.reason == "INTERNAL_DB"
    assert err_helpers.is_internal_db(e500)


def test_generated_http_omitempty_behavior(
    generated_protos: dict[str, Any],
    tmp_path: pathlib.Path,
) -> None:
    pb2_http = generated_protos["pb2_http"]

    # Default omitempty=true skips InternalPing (no google.api.http option)
    assert hasattr(pb2_http.TestServiceHTTPClient, "get_item")
    assert hasattr(pb2_http.TestServiceHTTPClient, "GetItem")
    assert pb2_http.OPERATION_TEST_SERVICE_GET_ITEM == "/testservice.v1.TestService/GetItem"
    assert pb2_http.OperationTestServiceGetItem == "/testservice.v1.TestService/GetItem"
    assert not hasattr(pb2_http.TestServiceHTTPClient, "internal_ping")

    # omitempty=false generates fallback POST for unary method without google.api.http
    out_dir = tmp_path / "omitempty_false"
    compile_test_protos(out_dir, http_opt="omitempty=false,omitempty_prefix=/api")
    http_file = (out_dir / "testservice" / "v1" / "testservice_pb2_http.py").read_text(encoding="utf-8")
    assert "def internal_ping(" in http_file
    assert "'/api/testservice.v1.TestService/InternalPing'" in http_file
