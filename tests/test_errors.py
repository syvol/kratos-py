"""Tests for kratos.errors and HTTP <-> gRPC status code conversion."""

from __future__ import annotations

import grpc
from google.rpc import error_details_pb2, status_pb2

from kratos import errors


class _FakeRpcError(Exception):
    def __init__(self, code: grpc.StatusCode, details: str, trailing_md: list[tuple[str, bytes]]) -> None:
        self._code = code
        self._details = details
        self._trailing_md = trailing_md
        super().__init__(details)

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return self._details

    def trailing_metadata(self) -> list[tuple[str, bytes]]:
        return self._trailing_md


def test_http_grpc_status_code_conversion() -> None:
    assert errors.to_grpc_code(200) == 0
    assert errors.to_grpc_code(400) == 3
    assert errors.to_grpc_code(401) == 16
    assert errors.to_grpc_code(403) == 7
    assert errors.to_grpc_code(404) == 5
    assert errors.to_grpc_code(409) == 10
    assert errors.to_grpc_code(412) == 9
    assert errors.to_grpc_code(429) == 8
    assert errors.to_grpc_code(errors.CLIENT_CLOSED) == 1
    assert errors.to_grpc_code(500) == 13
    assert errors.to_grpc_code(501) == 12
    assert errors.to_grpc_code(503) == 14
    assert errors.to_grpc_code(504) == 4

    assert errors.to_grpc_status_code(404) is grpc.StatusCode.NOT_FOUND
    assert errors.to_grpc_status_code(499) is grpc.StatusCode.CANCELLED

    assert errors.from_grpc_code(grpc.StatusCode.OK) == 200
    assert errors.from_grpc_code(grpc.StatusCode.CANCELLED) == 499
    assert errors.from_grpc_code(grpc.StatusCode.NOT_FOUND) == 404
    assert errors.from_grpc_code(grpc.StatusCode.DEADLINE_EXCEEDED) == 504
    assert errors.from_grpc_code(grpc.StatusCode.UNAUTHENTICATED) == 401
    assert errors.from_grpc_code(grpc.StatusCode.ALREADY_EXISTS) == 409
    assert errors.from_grpc_code(grpc.StatusCode.FAILED_PRECONDITION) == 412


def test_error_immutability_and_causal_chain() -> None:
    base = errors.not_found("USER_NOT_FOUND", "user %s missing" % "alice")
    with_md = base.with_metadata({"uid": "42"})
    assert base.metadata == {}
    assert with_md.metadata == {"uid": "42"}

    root = ValueError("db row absent")
    wrapped = with_md.with_cause(root)
    assert wrapped.cause is root
    assert wrapped.__cause__ is root

    outer = RuntimeError("wrapper")
    outer.__cause__ = wrapped
    assert base.is_error(outer)
    assert errors.code(outer) == 404
    assert errors.reason(outer) == "USER_NOT_FOUND"
    assert errors.is_not_found(outer)
    assert not errors.is_bad_request(outer)
    assert errors.code(None) == 200
    assert errors.reason(None) == ""


def test_error_grpc_status_round_trip() -> None:
    original = errors.not_found("USER_NOT_FOUND", "no such user").with_metadata({"tenant": "syvol"})
    rpc_st = original.to_grpc_status()
    assert isinstance(rpc_st, status_pb2.Status)
    assert rpc_st.code == errors.to_grpc_code(404)
    assert rpc_st.message == "no such user"

    fake_rpc = _FakeRpcError(
        grpc.StatusCode.NOT_FOUND,
        "no such user",
        [("grpc-status-details-bin", rpc_st.SerializeToString())],
    )
    decoded = errors.from_error(fake_rpc)
    assert decoded is not None
    assert decoded.code == 404
    assert decoded.reason == "USER_NOT_FOUND"
    assert decoded.message == "no such user"
    assert decoded.metadata == {"tenant": "syvol"}
    assert original.is_error(decoded)


def test_error_type_helpers() -> None:
    pairs = [
        (errors.bad_request, errors.is_bad_request, 400),
        (errors.unauthorized, errors.is_unauthorized, 401),
        (errors.forbidden, errors.is_forbidden, 403),
        (errors.not_found, errors.is_not_found, 404),
        (errors.conflict, errors.is_conflict, 409),
        (errors.too_many_requests, errors.is_too_many_requests, 429),
        (errors.client_closed, errors.is_client_closed, 499),
        (errors.internal_server, errors.is_internal_server, 500),
        (errors.service_unavailable, errors.is_service_unavailable, 503),
        (errors.gateway_timeout, errors.is_gateway_timeout, 504),
    ]
    for ctor, pred, expected_code in pairs:
        e = ctor("R", "msg")
        assert e.code == expected_code
        assert pred(e)
