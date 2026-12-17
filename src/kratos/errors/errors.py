"""Core Kratos Error implementation compatible with go-kratos v3."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from google.protobuf import any_pb2
from google.rpc import error_details_pb2, status_pb2

from kratos.errors import errors_pb2
from kratos.errors.status import from_grpc_code, to_grpc_code

UNKNOWN_CODE = 500
UNKNOWN_REASON = ""
SUPPORT_PACKAGE_IS_VERSION_1 = True


class Error(Exception):
    """Kratos status error shared across HTTP and gRPC transports."""

    def __init__(
        self,
        code: int,
        reason: str,
        message: str,
        metadata: Mapping[str, str] | None = None,
        cause: BaseException | None = None,
    ) -> None:
        self.code: int = int(code)
        self.reason: str = reason
        self.message: str = message
        self.metadata: dict[str, str] = dict(metadata) if metadata else {}
        self.cause: BaseException | None = cause
        super().__init__(self._format_str())
        if cause is not None:
            self.__cause__ = cause

    def _format_str(self) -> str:
        return (
            f"error: code = {self.code} reason = {self.reason} "
            f"message = {self.message} metadata = {self.metadata} cause = {self.cause}"
        )

    def __str__(self) -> str:
        return self._format_str()

    def __repr__(self) -> str:
        return (
            f"Error(code={self.code!r}, reason={self.reason!r}, "
            f"message={self.message!r}, metadata={self.metadata!r})"
        )

    def with_cause(self, cause: BaseException | None) -> Error:
        """Return a cloned Error with the given underlying cause."""
        cloned = clone(self)
        assert cloned is not None
        cloned.cause = cause
        cloned.__cause__ = cause
        return cloned

    def with_metadata(self, md: Mapping[str, str]) -> Error:
        """Return a cloned Error with the given metadata mapping."""
        cloned = clone(self)
        assert cloned is not None
        cloned.metadata = dict(md)
        return cloned

    def is_error(self, err: BaseException | None) -> bool:
        """Check whether err (or anything in its causal chain) matches code and reason."""
        se = _find_kratos_error(err)
        if se is None:
            return False
        return se.code == self.code and se.reason == self.reason

    def to_proto(self) -> errors_pb2.Status:
        """Convert this Error to an errors_pb2.Status protobuf message."""
        return errors_pb2.Status(
            code=self.code,
            reason=self.reason,
            message=self.message,
            metadata=self.metadata,
        )

    @classmethod
    def from_proto(
        cls,
        st: errors_pb2.Status,
        *,
        http_code: int | None = None,
    ) -> Error:
        """Construct an Error from an errors_pb2.Status protobuf message."""
        resolved_code = http_code if http_code is not None else (st.code or UNKNOWN_CODE)
        return cls(
            code=resolved_code,
            reason=st.reason,
            message=st.message,
            metadata=dict(st.metadata),
        )

    def to_grpc_status(self) -> status_pb2.Status:
        """Convert this Error into a google.rpc.Status carrying google.rpc.ErrorInfo."""
        detail = any_pb2.Any()
        detail.Pack(
            error_details_pb2.ErrorInfo(
                reason=self.reason,
                metadata=self.metadata,
            )
        )
        return status_pb2.Status(
            code=to_grpc_code(self.code),
            message=self.message,
            details=[detail],
        )


def new(code: int, reason: str, message: str) -> Error:
    """Create a new Kratos Error."""
    return Error(code=code, reason=reason, message=message)


def newf(code: int, reason: str, fmt: str, *args: Any) -> Error:
    """Create a new Kratos Error with %-formatted message."""
    msg = fmt % args if args else fmt
    return Error(code=code, reason=reason, message=msg)


def clone(err: Error | None) -> Error | None:
    """Deep clone an Error."""
    if err is None:
        return None
    return Error(
        code=err.code,
        reason=err.reason,
        message=err.message,
        metadata=dict(err.metadata),
        cause=err.cause,
    )


def _find_kratos_error(err: BaseException | None) -> Error | None:
    visited: set[int] = set()
    cur: BaseException | None = err
    while cur is not None and id(cur) not in visited:
        visited.add(id(cur))
        if isinstance(cur, Error):
            return cur
        next_err = getattr(cur, "cause", None)
        if next_err is None:
            next_err = cur.__cause__
        cur = next_err
    return None


def _extract_rpc_status(err: BaseException) -> status_pb2.Status | None:
    """Extract google.rpc.Status from a gRPC RpcError if present."""
    try:
        from grpc_status import rpc_status

        st = rpc_status.from_call(err)
        if st is not None:
            return st
    except Exception:
        pass

    trailing_fn = getattr(err, "trailing_metadata", None)
    if callable(trailing_fn):
        try:
            trailing = trailing_fn()
            if trailing:
                for k, v in trailing:
                    if k == "grpc-status-details-bin" and isinstance(v, (bytes, bytearray)):
                        st = status_pb2.Status()
                        st.ParseFromString(bytes(v))
                        return st
        except Exception:
            pass
    return None


def from_error(err: BaseException | None) -> Error | None:
    """Convert any exception (including Error chains and gRPC RpcError) into Error."""
    if err is None:
        return None

    found = _find_kratos_error(err)
    if found is not None:
        return found

    # Duck-type detection for grpc.RpcError / grpc.aio.AioRpcError
    code_fn = getattr(err, "code", None)
    details_fn = getattr(err, "details", None)
    if callable(code_fn) and callable(details_fn):
        grpc_code = code_fn()
        http_code = from_grpc_code(grpc_code)
        message = details_fn() or ""
        rpc_st = _extract_rpc_status(err)
        if rpc_st is not None:
            for detail in rpc_st.details:
                if detail.Is(error_details_pb2.ErrorInfo.DESCRIPTOR):
                    info = error_details_pb2.ErrorInfo()
                    detail.Unpack(info)
                    return Error(
                        code=http_code,
                        reason=info.reason,
                        message=rpc_st.message or message,
                        metadata=dict(info.metadata),
                        cause=err,
                    )
            if rpc_st.message:
                message = rpc_st.message
        return Error(
            code=http_code,
            reason=UNKNOWN_REASON,
            message=message,
            cause=err,
        )

    return Error(
        code=UNKNOWN_CODE,
        reason=UNKNOWN_REASON,
        message=str(err),
        cause=err,
    )


def code(err: BaseException | None) -> int:
    """Return the HTTP status code for err (200 if None)."""
    if err is None:
        return 200
    se = from_error(err)
    assert se is not None
    return se.code


def reason(err: BaseException | None) -> str:
    """Return the error reason string for err ('' if None)."""
    if err is None:
        return UNKNOWN_REASON
    se = from_error(err)
    assert se is not None
    return se.reason


__all__ = [
    "UNKNOWN_CODE",
    "UNKNOWN_REASON",
    "SUPPORT_PACKAGE_IS_VERSION_1",
    "Error",
    "new",
    "newf",
    "clone",
    "from_error",
    "code",
    "reason",
]
