# kratos-py

与 [go-kratos v3](https://github.com/go-kratos/kratos) 协议完全互通的 Python 异步微服务客户端工具库（Async-only / 官方 Protobuf / 内置 Python `protoc` 代码生成插件）。

## 核心特性

- **Async-First + `contextvars`**：基于 `asyncio` 与标准库 `contextvars` 隐式透传 `Transport`、`Metadata`、`Peer`，无需在业务调用中层层传递 `ctx`。
- **HTTP Client（`kratos.transport.http`）**：
  - 基于 `httpx.AsyncClient`，支持 Unary、`google.api.HttpBody`、Path/Query Protobuf 反射编码（`build_path` / `encoding.form`）。
  - 完整对齐 `go-kratos` v3 HTTP 流式协议：**SSE**（服务端流，支持 `event: message` / `event: error`）与 **WebSocket**（客户端流 / 双向流，支持 Lazy Open、具名 `body` 子字段、`\x1eend` / `\x1eerror:` 控制帧）。
- **gRPC Client（`kratos.transport.grpc`）**：
  - 提供兼容 `grpc.aio.Channel` 协议的 `ClientChannel`，可直接传入原生 `grpcio-tools` 生成的 `Stub`（无需修改生成代码）。
  - 支持 Unary、ServerStream、ClientStream、BidiStream，内置 `SubChannelPool` 突破 `grpcio` C-Core 限制，实现完整 Kratos `Discovery` + `Selector` 负载均衡。
- **统一错误处理与元数据透传**：
  - 统一 `kratos.errors.Error`（HTTP JSON/ProtoJSON `Status` 与 gRPC `google.rpc.ErrorInfo` 双向转换，含 `499 ClientClosed <-> CANCELLED`）。
  - `middleware.metadata` 对齐 `go-kratos` 的 `x-md-global-*` 透传与非 ASCII / `%` 的 `PathEscape` 百分号编解码。
- **统一中间件与治理能力**：
  - `middleware.chain`、`selector`（按 operation 路由）、`metadata`、`recovery`、`logging`（支持 `Redacter`）、`circuitbreaker`（Google SRE 自适应熔断）、`contrib.otel.tracing`。
  - `selector` 支持 `WRR`（默认）、`P2C` + `EWMA`、`Random`、FNV-1a 一致性哈希 `Subset(25)`、`NodeFilter`（`version` / `metadata`）。
- **内置 Python `protoc` 插件**：安装 `kratos-py` 即自带 `protoc-gen-py-http` 与 `protoc-gen-py-errors`，无需安装 Go 环境。

## 安装

```bash
# 基础安装（HTTP Client + Protobuf + protoc 插件）
uv add kratos-py

# 按需启用 gRPC / WebSocket / OpenTelemetry / protoc 工具链
uv add "kratos-py[grpc,ws,otel,protoc]"
# 或安装全部可选依赖
uv add "kratos-py[all]"
```

## 代码生成（`protoc` / `buf`）

### 使用 `grpc_tools.protoc`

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

`protoc-gen-py-http` 支持与 `protoc-gen-go-http` 一致的参数：`--py-http_opt=omitempty=false,omitempty_prefix=/api`。

### 使用 `buf.gen.yaml`

```yaml
version: v2
plugins:
  - local: protoc-gen-py-http
    out: gen
    opt:
      - omitempty=true
  - local: protoc-gen-py-errors
    out: gen
```

## 快速上手

### 1. HTTP Client（Unary / SSE / WebSocket）

```python
import asyncio
from kratos import errors, metadata, middleware
from kratos.transport import http
from helloworld.v1 import greeter_pb2, greeter_pb2_http, error_reason_pb2_errors


async def main() -> None:
    async with http.Client(
        "http://127.0.0.1:8000",
        timeout=3.0,
        middlewares=[
            middleware.recovery.client(),
            middleware.logging.client(),
            middleware.metadata.client(),
            middleware.circuitbreaker.client(),
        ],
    ) as client:
        greeter = greeter_pb2_http.GreeterHTTPClient(client)

        with metadata.append_to_client_context("x-md-global-user", "张三"):
            try:
                reply = await greeter.say_hello(greeter_pb2.HelloRequest(name="kratos"))
                print(reply.message)
            except errors.Error as err:
                if error_reason_pb2_errors.is_user_not_found(err):
                    print("用户不存在:", err.message)


asyncio.run(main())
```

### 2. gRPC Client（直接配合原生 `grpcio-tools` Stub）

```python
import asyncio
from kratos import metadata, middleware, registry
from kratos.selector import filter as node_filter, p2c
from kratos.transport import grpc as kgrpc
from helloworld.v1 import greeter_pb2, greeter_pb2_grpc


async def main() -> None:
    # 可接入任意实现 kratos.registry.Discovery 协议的自定义发现源
    disc = registry.MemoryDiscovery(
        {
            "helloworld": [
                registry.ServiceInstance(
                    id="1",
                    name="helloworld",
                    version="v1",
                    endpoints=["grpc://127.0.0.1:9000"],
                )
            ]
        }
    )

    async with kgrpc.ClientChannel(
        "discovery:///helloworld",
        discovery=disc,
        block=True,
        selector_builder=p2c.new_builder(),
        node_filters=[node_filter.version("v1")],
        middlewares=[middleware.metadata.client(), middleware.logging.client()],
        stream_middlewares=[middleware.metadata.client()],
    ) as channel:
        stub = greeter_pb2_grpc.GreeterStub(channel)
        with metadata.append_to_client_context("x-md-global-uid", "42"):
            reply = await stub.SayHello(greeter_pb2.HelloRequest(name="kratos"))
            print(reply.message)


asyncio.run(main())
```

## 开发与测试

```bash
uv sync
uv run pytest -v
```
