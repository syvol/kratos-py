# kratos-py

[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://syvol.github.io/kratos-py/)

与 [go-kratos v3](https://github.com/go-kratos/kratos) 协议完全互通的 Python 异步微服务框架（Client + Server + `kratos.App` + Python `protoc` 插件，Async-only / 官方 Protobuf）。

> **完整中文教程与使用文档**：https://syvol.github.io/kratos-py/

## 核心特性

- **Async-First + `contextvars`**：基于 `asyncio` 与标准库 `contextvars` 隐式透传 `Transport`、`Metadata`、`Peer`、`AppInfo`，下游 RPC 自动透传 `x-md-global-*` 元数据。
- **HTTP Client & ASGI 3.0 HTTP Server（`kratos.transport.http`）**：
  - Client 基于 `httpx.AsyncClient`，Server 原生兼容 **ASGI 3.0**（可直接挂载或由 `uvicorn` 托管，支持 `httpx.ASGITransport` 零端口测试）。
  - 完整支持 Google HTTP 路径模板（`{id}`、`{user.id}`、`{name=shelves/*/books/*}`、`additional_bindings`）、Query/Path 双向 Protobuf 编解码、`google.api.HttpBody`。
  - 完整对齐 `go-kratos` v3 HTTP 流式协议：**SSE**（服务端流，支持 `stream.send` 与 `async def ...: yield` 两种风格，支持 `event: message` / `event: error`）与 **WebSocket**（客户端流 / 双向流，支持 Lazy Open、具名 `body` 子字段、`\x1eend` / `\x1eerror:` 控制帧）。
- **gRPC Client & Server（`kratos.transport.grpc`）**：
  - `ClientChannel` 鸭子类型兼容 `grpc.aio.Channel`，直接配合原生未修改的 `grpcio-tools` `Stub` 使用，内置 `SubChannelPool` 实现 `Discovery` + `Selector` 负载均衡。
  - `Server` 封装 `grpc.aio.Server`，可直接传入 `add_<Svc>Servicer_to_server(servicer, srv)`，自动将 `raise errors.Error(...)` 转换为 `google.rpc.Status` + `ErrorInfo`，内置 `grpc.health.v1` 健康检查与 `grpc.reflection` 反射。
- **`kratos.App` 生命周期管理**：统一管理多协议 Server 启停、优雅退出信号（`SIGINT`/`SIGTERM`）、服务注册/注销（`Registrar`）以及 `before_start` / `after_start` / `before_stop` / `after_stop` 钩子。
- **统一中间件与治理能力**：
  - `middleware.chain`、`Matcher`、`selector`、`metadata`（对齐 `PathEscape` 中文/`%` 转义）、`recovery`、`logging`（支持 `Redacter`）、`circuitbreaker`（SRE 自适应熔断）、`ratelimit`（BBR / TokenBucket 限流）、`contrib.otel.tracing`（Client & Server 双向 W3C TraceContext 传递）。
  - `selector` 支持 `WRR`（默认）、`P2C` + `EWMA`、`Random`、FNV-1a 一致性哈希 `Subset(25)`、`NodeFilter`。
  - **零额外依赖 Kubernetes 服务发现（`kratos.contrib.registry.kubernetes.KubeDiscovery`）**：对标 Go `sercand/kuberesolver`，基于 `httpx` 直连 API Server 实时 Watch `Endpoints` / `EndpointSlices`，自动支持 Projected Token 轮换、`410 Gone` 重拉与 `zone` 同可用区路由，HTTP/gRPC 客户端通用。
- **内置 Python `protoc` 插件**：安装 `kratos-py` 即自带 `protoc-gen-py-http`（同时生成 HTTP Server 与 HTTP Client）和 `protoc-gen-py-errors`，无需安装 Go 环境。

## 安装

```bash
# 基础安装（HTTP Client + ASGI HTTP Server + Protobuf + protoc 插件）
uv add kratos-py

# 按需启用 uvicorn 独立运行 / gRPC / WebSocket / OpenTelemetry / protoc 工具链
uv add "kratos-py[server,grpc,ws,otel,protoc]"
# 或安装全部可选依赖
uv add "kratos-py[all]"
```

## 代码生成（`protoc` / `buf`）

```bash
uv run python -m grpc_tools.protoc \
  -I ./api \
  -I ./third_party \
  --python_out=./gen \
  --pyi_out=./gen \
  --grpc_python_out=./gen \
  --py-http_out=./gen \
  --py-errors_out=./gen \
  api/helloworld/v1/greeter.proto \
  api/helloworld/v1/error_reason.proto
```

`protoc-gen-py-http` 支持 `--py-http_opt=omitempty=false,omitempty_prefix=/api`；同一份 `*_pb2_http.py` 会生成：
- `OPERATION_<SVC>_<METHOD>` 常量
- `<Svc>HTTPServer` 协议与 `register_<svc>_http_server(server, impl)`（含 `additional_bindings`）
- `<Svc>HTTPClient` 强类型异步客户端

## 快速上手

### 1. 服务端（HTTP + gRPC 双协议 + `kratos.App`）

```python
import asyncio
import kratos
from kratos import errors, metadata, middleware
from kratos.transport import grpc as kgrpc, http
from helloworld.v1 import greeter_pb2, greeter_pb2_grpc, greeter_pb2_http


class GreeterService(greeter_pb2_grpc.GreeterServicer):
    async def say_hello(self, req: greeter_pb2.HelloRequest) -> greeter_pb2.HelloReply:
        if not req.name:
            raise errors.bad_request("INVALID_NAME", "name is required")
        md = metadata.from_server_context()
        caller = md.get("x-md-global-user") if md else ""
        return greeter_pb2.HelloReply(message=f"Hello {req.name} (from {caller})")

    # 兼容原生 grpcio-tools 方法名
    async def SayHello(self, request, context):
        return await self.say_hello(request)


async def main() -> None:
    svc = GreeterService()

    http_srv = http.Server(
        address="0.0.0.0:8000",
        middlewares=[
            middleware.recovery.server(),
            middleware.logging.server(),
            middleware.metadata.server(),
            middleware.ratelimit.server(),
        ],
    )
    greeter_pb2_http.register_greeter_http_server(http_srv, svc)

    grpc_srv = kgrpc.Server(
        address="0.0.0.0:9000",
        middlewares=[
            middleware.recovery.server(),
            middleware.logging.server(),
            middleware.metadata.server(),
        ],
    )
    greeter_pb2_grpc.add_GreeterServicer_to_server(svc, grpc_srv)

    app = kratos.App(
        name="helloworld",
        version="v1.0.0",
        servers=[http_srv, grpc_srv],
    )
    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
```

### 2. 客户端（HTTP & gRPC）

```python
import asyncio
from kratos import errors, metadata, middleware
from kratos.transport import grpc as kgrpc, http
from helloworld.v1 import greeter_pb2, greeter_pb2_grpc, greeter_pb2_http


async def main() -> None:
    async with http.Client(
        "http://127.0.0.1:8000",
        middlewares=[middleware.metadata.client(), middleware.circuitbreaker.client()],
    ) as client:
        greeter = greeter_pb2_http.GreeterHTTPClient(client)
        with metadata.append_to_client_context("x-md-global-user", "张三"):
            reply = await greeter.say_hello(greeter_pb2.HelloRequest(name="kratos"))
            print("HTTP:", reply.message)

    async with kgrpc.ClientChannel(
        "127.0.0.1:9000",
        middlewares=[middleware.metadata.client()],
    ) as channel:
        stub = greeter_pb2_grpc.GreeterStub(channel)
        with metadata.append_to_client_context("x-md-global-user", "张三"):
            reply = await stub.SayHello(greeter_pb2.HelloRequest(name="kratos"))
            print("gRPC:", reply.message)


asyncio.run(main())
```

## 开发、测试与本地文档预览

```bash
uv sync
uv run pytest -v

# 本地热重载预览教程站点
uv run --group docs mkdocs serve
```
