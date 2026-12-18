# 错误处理与元数据透传

在多语言微服务架构中，最容易产生割裂的是“错误码不统一”与“上下游链路 Header 丢失/乱码”。`kratos-py` 在这两点上与 `go-kratos` v3 做了像素级对齐。

---

## 一、统一错误体系 (`kratos.errors`)

### 1. `Error` 数据结构

无论底层通过 HTTP JSON/ProtoJSON 还是 gRPC `google.rpc.Status` 传输，错误最终都会统一表达为 `kratos.errors.Error`（继承自 Python `Exception`）：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `code` | `int` | HTTP 状态码（默认 `500`） |
| `reason` | `str` | 业务错误原因枚举名（如 `"USER_NOT_FOUND"`） |
| `message` | `str` | 人类可读的错误描述 |
| `metadata` | `dict[str, str]` | 结构化附加键值对（跨网络透传） |
| `cause` | `BaseException \| None` | 本地根因异常（同步绑定 `__cause__`，不对外泄露） |

### 2. 构造、附加上下文与判断

`with_metadata()` 和 `with_cause()` 均采用**不可变克隆**语义，不会污染全局错误模板：

```python
from kratos import errors

# 1. 使用内置 HTTP 状态构造器
err = errors.not_found("USER_NOT_FOUND", "user 42 missing").with_metadata({"uid": "42"})

# 2. 包装本地根因异常
try:
    1 / 0
except ZeroDivisionError as exc:
    wrapped = errors.internal_server("CALC_FAILED", "divide error").with_cause(exc)

# 3. 沿因果链安全解析任意异常
se = errors.from_error(wrapped)
print(errors.code(wrapped), errors.reason(wrapped))  # 500 CALC_FAILED
assert errors.is_internal_server(wrapped)

# 4. 推荐使用 protoc-gen-py-errors 生成的强类型函数
# raise err_reason.error_user_not_found("user %s missing", uid)
# if err_reason.is_user_not_found(err): ...
```

### 3. HTTP ↔ gRPC 状态码对照表

完全对齐 `go-kratos/transport/http/status/status.go`：

| HTTP 状态码 | 便捷构造器 / 判断函数 | 对应 gRPC `StatusCode` |
| :---: | :--- | :--- |
| `200` | *(无错误)* | `OK (0)` |
| `400` | `bad_request` / `is_bad_request` | `INVALID_ARGUMENT (3)` / `OUT_OF_RANGE (11)` |
| `401` | `unauthorized` / `is_unauthorized` | `UNAUTHENTICATED (16)` |
| `403` | `forbidden` / `is_forbidden` | `PERMISSION_DENIED (7)` |
| `404` | `not_found` / `is_not_found` | `NOT_FOUND (5)` |
| `409` | `conflict` / `is_conflict` | `ABORTED (10)` / `ALREADY_EXISTS (6)` |
| `412` | `new(412, ...)` | `FAILED_PRECONDITION (9)` |
| `429` | `too_many_requests` / `is_too_many_requests` | `RESOURCE_EXHAUSTED (8)` |
| **`499`** | `client_closed` / `is_client_closed` | **`CANCELLED (1)`** |
| `500` | `internal_server` / `is_internal_server` | `INTERNAL (13)` / `UNKNOWN (2)` / `DATA_LOSS (15)` |
| `501` | `new(501, ...)` | `UNIMPLEMENTED (12)` |
| `503` | `service_unavailable` / `is_service_unavailable` | `UNAVAILABLE (14)` |
| `504` | `gateway_timeout` / `is_gateway_timeout` | `DEADLINE_EXCEEDED (4)` |

---

## 二、元数据透传 (`kratos.metadata` + `middleware.metadata`)

### 1. 传播机制与 `contextvars`

在多跳调用链（`Gateway -> Service A -> Service B`）中，只要服务端启用了 `middleware.metadata.server()`、客户端启用了 `middleware.metadata.client()`，**所有以 `x-md-global-` 开头的元数据都会经由 `contextvars` 自动向下游透传**，无需手动在业务参数间搬运：

```mermaid
sequenceDiagram
    participant Client as 上游调用方
    participant SvcA as Python 服务 A (Server + Client)
    participant SvcB as 下游服务 B (Python / go-kratos)

    Client->>SvcA: Header: x-md-global-user=%E5%BC%A0%E4%B8%89<br/>Header: x-md-local-token=secret
    Note over SvcA: middleware.metadata.server()<br/>提取 x-md-* 并解码为 "张三"<br/>写入 server_context (contextvars)
    Note over SvcA: 业务函数直接发起下游调用<br/>middleware.metadata.client() 自动读取<br/>server_context 中 x-md-global-* 前缀
    SvcA->>SvcB: Header: x-md-global-user=%E5%BC%A0%E4%B8%89<br/>(x-md-local-token 不会外泄)
```

### 2. 在业务代码中读写 Metadata

```python
from kratos import metadata

# --- 客户端：临时附加元数据（退出 with 块自动还原，并发协程间隔离）---
with metadata.append_to_client_context("x-md-global-user", "张三", "x-md-global-tenant", "syvol"):
    await greeter.say_hello(req)

# 也可以传入多值映射
with metadata.merge_to_client_context({"x-md-global-roles": ["admin", "editor"]}):
    await greeter.say_hello(req)

# --- 服务端：读取上游传入的元数据 ---
md = metadata.from_server_context()
if md is not None:
    user = md.get("x-md-global-user")         # "张三"（已自动解码）
    roles = md.values("x-md-global-roles")    # ["admin", "editor"]
```

### 3. 常量元数据与自定义前缀

```python
from kratos import middleware

# 客户端：附加固定本地标识 + 自定义透传前缀
client_md_mw = middleware.metadata.client(
    constants={"x-md-local-caller": "ai-orchestrator"},
    prefixes=("x-md-global-", "x-tenant-"),
)

# 服务端：放行指定前缀进入 server_context
server_md_mw = middleware.metadata.server(
    prefixes=("x-md-", "x-tenant-"),
)
```

### 4. 非 ASCII（中文）与 `%` 字符编码兼容

HTTP Header 与 gRPC ASCII Metadata 不允许直接携带中文等非 ASCII 字节。`kratos-py` 的 `middleware.metadata` 对齐了 `go-kratos` 的 `needsEscape` / `url.PathEscape` / `url.PathUnescape` 规则：

- 纯 ASCII 且不含 `%` 的值保持原样零开销传输；
- 包含非 ASCII 字符、控制字符或 `%` 的值（如 `"你好%world/test"`）自动按 Go `url.PathEscape` 规则百分号编码为 `"%E4%BD%A0%E5%A5%BD%25world%2Ftest"`；
- 服务端自动逆向解码，保证 Go ↔ Python 双向中文元数据零乱码。
