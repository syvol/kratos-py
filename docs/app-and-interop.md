# App 生命周期与 `go-kratos` 跨语言互通

本章介绍如何使用 `kratos.App` 编排多协议微服务的启停流程，以及在混合语言集群中如何让 `kratos-py` 与 `go-kratos` v3 无缝协作。

---

## 一、`kratos.App` 生命周期编排

`kratos.App` 对标 `go-kratos/app.go`，负责将多个 `transport.Server`（HTTP、gRPC 或自定义后台 Worker）、`Registrar`、生命周期钩子与操作系统退出信号（`SIGINT` / `SIGTERM`）串联成严格有序的状态机：

```mermaid
sequenceDiagram
    participant Main as asyncio.run(app.run())
    participant Hooks as Lifecycle Hooks
    participant Srvs as HTTP & gRPC Servers
    participant Reg as Registrar

    Main->>Srvs: 1. endpoint() 预绑定端口（支持 :0 动态端口）
    Main->>Hooks: 2. 执行 before_start 钩子
    Main->>Srvs: 3. 并发启动所有 Server 并等待 wait_started()
    Main->>Reg: 4. register(ServiceInstance) 注册实例（含所有 Endpoint）
    Main->>Hooks: 5. 执行 after_start 钩子
    Note over Main: 监听 SIGINT / SIGTERM 或 app.stop()
    Main->>Hooks: 6. 执行 before_stop 钩子
    Main->>Reg: 7. deregister(ServiceInstance) 摘除流量
    Main->>Srvs: 8. 并发优雅关闭所有 Server（带 stop_timeout）
    Main->>Hooks: 9. 执行 after_stop 钩子
```

### 完整配置示例

```python
import asyncio
import kratos
from kratos.transport import grpc as kgrpc, http


async def init_db() -> None:
    print("正在预热数据库连接池...", kratos.from_app_context().name)


async def close_db() -> None:
    print("已释放数据库连接池")


async def main() -> None:
    http_srv = http.Server(address="0.0.0.0:8000")
    grpc_srv = kgrpc.Server(address="0.0.0.0:9000")
    # ... 注册你的 HTTP / gRPC 路由 ...

    app = kratos.App(
        id="order-pod-01",                     # 省略时自动生成 UUID
        name="order-service",
        version="v1.4.0",
        metadata={"zone": "cn-east-1"},
        servers=[http_srv, grpc_srv],
        registrar=my_registrar,                # 可选：任何实现 Registrar 协议的对象
        registrar_timeout=10.0,
        stop_timeout=5.0,
        before_start=[init_db],                # 支持同步或异步函数
        after_start=[lambda: print("started:", app.endpoint)],
        before_stop=[lambda: print("draining traffic...")],
        after_stop=[close_db],
    )
    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
```

!!! note "关于信号托管"
    `http.Server` 内部托管 `uvicorn` 时已自动禁用 `uvicorn` 的默认信号劫持（`install_signal_handlers`），确保收到 `Ctrl+C` (`SIGINT`) 或 K8s `SIGTERM` 时始终由 `kratos.App` 统一执行“先注销服务 → 再优雅停机 → 最后执行 `after_stop`”。

---

## 二、`go-kratos` (Go) ↔ `kratos-py` (Python) 跨语言互通指南

### 典型混合架构

```mermaid
flowchart LR
    GW["API Gateway / Go BFF<br/>(go-kratos v3)"]
    PyAI["AI / 算法服务<br/>(kratos-py HTTP + gRPC)"]
    GoCore["核心交易/用户服务<br/>(go-kratos v3)"]

    GW -- "gRPC / HTTP SSE / WebSocket<br/>x-md-global-* + traceparent" --> PyAI
    PyAI -- "kratos.transport.grpc / http<br/>自动透传 x-md-global-* & OTel" --> GoCore
```

### 1. 共享 Proto 契约仓库（`buf.gen.yaml` 同时生成 Go & Python）

```yaml
version: v2
plugins:
  # Go 侧（go-kratos v3）
  - local: protoc-gen-go
    out: gen/go
    opt: paths=source_relative
  - local: protoc-gen-go-grpc
    out: gen/go
    opt: paths=source_relative
  - local: protoc-gen-go-http
    out: gen/go
    opt: paths=source_relative
  - local: protoc-gen-go-errors
    out: gen/go
    opt: paths=source_relative

  # Python 侧（kratos-py）
  - remote: buf.build/protocolbuffers/python
    out: gen/python
  - remote: buf.build/protocolbuffers/pyi
    out: gen/python
  - remote: buf.build/grpc/python
    out: gen/python
  - local: protoc-gen-py-http
    out: gen/python
  - local: protoc-gen-py-errors
    out: gen/python
```

### 2. 跨语言联调核对清单

| 检查项 | 行为说明 |
| :--- | :--- |
| **HTTP Content-Type** | `protoc-gen-py-http` 与 `protoc-gen-go-http` 均默认发送 `Accept: application/protojson` 与 `Content-Type: application/protojson`；若对面是老版 `go-kratos` v2（仅注册 `json`），可通过 `http.ContentType("application/json")` + `http.Accept("application/json")` 覆盖。 |
| **枚举与默认值** | `protojson` 开启 `always_print_fields_with_no_presence=True` 与 `ignore_unknown_fields=True`，Go/Python 双方字段增减向前兼容。 |
| **业务错误互认** | Go 侧 `ErrorUserNotFound(...)` 经 HTTP JSON 或 gRPC `google.rpc.ErrorInfo` 返回后，Python 侧可直接用 `is_user_not_found(err)` 判定；反之 Python `raise error_user_not_found(...)` 后 Go 侧可直接用 `IsUserNotFound(err)` 判定。 |
| **中文 Metadata** | 双方均启用 `metadata` 中间件时，中文及 `%` 值按相同 `PathEscape` 规则编解码，双向零乱码。 |
| **Query 里的 Duration & FieldMask** | Python `decode_values` 原生兼容 Go `time.Duration.String()`（如 `1m30s`、`500ms`）与 camelCase `FieldMask`（如 `updateMask=userName,createdAt`）。 |
| **注册中心 Endpoints 格式** | `ServiceInstance.endpoints` 统一使用 `http://host:port`、`https://host:port`、`grpc://host:port`、`grpcs://host:port`，与 `go-kratos` v3 完全一致。 |
