# kratos-py

**`kratos-py`** 是一个面向 Python 3.11+ 的纯异步（`asyncio`）微服务开发框架与工具集，在传输协议、错误模型、元数据透传、流式通信、负载均衡与 Protobuf 代码生成规范上与 **[go-kratos v3](https://github.com/go-kratos/kratos)** 保持 100% 互通。

无论你是想在 Python 服务（例如 AI / LLM 推理、数据处理、编排服务）中直接调用现有的 `go-kratos` 集群，还是使用同一套 `.proto` 契约构建 Python HTTP + gRPC 双协议微服务，`kratos-py` 都能提供开箱即用的体验。

---

## 核心架构总览

```mermaid
flowchart TB
    subgraph App["kratos.App 生命周期管理"]
        Hooks["before_start / after_start / before_stop / after_stop<br/>OS Signal (SIGINT / SIGTERM) / Registrar 注册与注销"]
    end

    subgraph ServerSide["服务端 (Server)"]
        HTTPServer["http.Server (ASGI 3.0 + uvicorn)<br/>Google HTTP Router / SSE / WebSocket"]
        GRPCServer["grpc.Server (grpc.aio)<br/>Health / Reflection / 自动错误转换"]
    end

    subgraph Core["统一治理层 (contextvars 隐式上下文)"]
        MW["Middleware 洋葱模型<br/>recovery · logging · metadata · ratelimit · circuitbreaker · otel"]
        Codec["Encoding & Errors<br/>protojson · json · proto · form · KratosError (ErrorInfo)"]
    end

    subgraph ClientSide["客户端 (Client)"]
        Sel["Discovery + Resolver + Subset(25) + Selector<br/>WRR / P2C(EWMA) / Random / NodeFilter"]
        HTTPClient["http.Client (httpx / websockets)<br/>Unary · HttpBody · SSE · WebSocket"]
        GRPCClient["grpc.ClientChannel (SubChannelPool)<br/>原生兼容 grpcio-tools Stub"]
    end

    App --> ServerSide
    HTTPServer --> MW
    GRPCServer --> MW
    MW --> Codec
    MW --> Sel
    Sel --> HTTPClient
    Sel --> GRPCClient
```

---

## 设计哲学

1. **Async-First 与 `contextvars`**：
   全面拥抱 Python `async/await`，不再在每个业务函数上层层透传 Go 风格的 `ctx` 参数。`Transport`、`Metadata`、`Peer` 和 `AppInfo` 均通过标准库 `contextvars` 在协程链路中自动传播，且并发任务间严格隔离。
2. **官方 Protobuf 生态**：
   直接基于 `google.protobuf`（>= 5.x）与 `grpcio-tools`，完整支持 `google.api.http`、`google.api.HttpBody`、`google.rpc.ErrorInfo` 以及 Well-Known Types（`Timestamp`、`Duration`、`FieldMask`、`Wrappers`）。
3. **内置纯 Python `protoc` 插件**：
   安装 `kratos-py` 后即自带 `protoc-gen-py-http` 与 `protoc-gen-py-errors` 两个命令行插件，Python 开发者无需安装 Go 工具链即可生成强类型 HTTP Client/Server 桩代码与业务错误辅助函数。
4. **协议抽象与极简核心**：
   核心仅依赖 `protobuf`、`googleapis-common-protos` 与 `httpx`，其余能力（`uvicorn`、`grpcio`、`websockets`、`opentelemetry`、`grpcio-tools`）均通过按需 Extras 安装；服务发现内置标准协议抽象、内存实现以及**零额外依赖的 Kubernetes 原生发现（`kratos.contrib.registry.kubernetes.KubeDiscovery`，支持 `Endpoints` / `EndpointSlices` Watch）**，同时方便零负担接入企业自有注册中心。

---

## 与 `go-kratos` v3 协议互通矩阵

| 能力 | `go-kratos` v3 | `kratos-py` | 互通说明 |
| :--- | :--- | :--- | :--- |
| HTTP Unary | `application/protojson` / `json` / `proto` | `encoding.protojson` / `json` / `proto` | 默认 `EmitUnpopulated=True`、`DiscardUnknown=True` |
| HTTP Path & Query | `BuildPath` / `encoding/form` | `http.build_path` / `encoding.form_codec` | 支持嵌套点路径、List、Map `a[k]=v`、FieldMask、Go Duration |
| 二进制直传 | `google.api.HttpBody` | `google.api.httpbody_pb2.HttpBody` | 请求体与响应体均透传原始字节与 `content_type` |
| HTTP 服务端流 | SSE (`text/event-stream`) | `SSEClientStream` / `SSEServerStream` | 对齐 `event: message` 与 `event: error` 帧格式 |
| HTTP 客户端/双向流 | WebSocket (`\x1eend` / `\x1eerror:`) | `WebSocketClientStream` / `WebSocketServerStream` | 支持 Lazy Open 与具名 `body` 子字段拆包 |
| gRPC 四种模式 | `grpc-go` + `selector` balancer | `ClientChannel` (`SubChannelPool`) + `grpc.Server` | 原生兼容未修改的 `grpcio-tools` `Stub` 与 `Servicer` |
| 统一错误模型 | HTTP `Status` + gRPC `ErrorInfo` | `kratos.errors.Error` | 完整映射 17 种状态码，包含 `499 ClientClosed` |
| 元数据透传 | `x-md-global-*` + `url.PathEscape` | `middleware.metadata` | 中文及 `%` 等非 ASCII 字符双向编解码字节级对齐 |
| 负载均衡与子集 | `Subset(25)` FNV-1a + `WRR` / `P2C(EWMA)` | `kratos.selector` | 160 虚拟节点 FNV-1a 32-bit 一致性哈希 |

---

## 安装指南

推荐使用 [uv](https://docs.astral.sh/uv/) 管理项目环境（要求 Python **>= 3.11**）：

=== "从 Git 仓库安装（推荐）"

    ```bash
    # 安装全部功能（HTTP Server + gRPC + WebSocket + OTel + protoc 工具链）
    uv add "kratos-py[all] @ git+https://github.com/syvol/kratos-py.git"

    # 仅作为轻量 HTTP Client 使用
    uv add "kratos-py @ git+https://github.com/syvol/kratos-py.git"
    ```

=== "按需选择 Extras"

    | Extra | 包含依赖 | 适用场景 |
    | :--- | :--- | :--- |
    | *(默认)* | `protobuf`, `googleapis-common-protos`, `httpx` | HTTP Unary/SSE Client、ASGI HTTP Server、错误处理、中间件、Protoc 插件 |
    | `[server]` | `uvicorn` | 独立监听 TCP 端口运行 `http.Server` |
    | `[grpc]` | `grpcio`, `grpcio-status`, `grpcio-health-checking`, `grpcio-reflection` | gRPC Client & Server（含健康检查与反射） |
    | `[ws]` | `websockets` | HTTP WebSocket 客户端流与双向流 |
    | `[otel]` | `opentelemetry-api` | OpenTelemetry Client & Server 分布式追踪中间件 |
    | `[protoc]` | `grpcio-tools` | 本地通过 `python -m grpc_tools.protoc` 生成代码 |
    | `[all]` | 以上全部 | 全功能微服务开发与联调 |

---

## 阅读路线

- **新手入门**：直接从 [5 分钟快速上手](quickstart.md) 开始，跑通一个完整的 HTTP + gRPC 双协议微服务。
- **契约与生成**：阅读 [代码生成](codegen.md) 掌握 `protoc-gen-py-http` 与 `protoc-gen-py-errors` 的全部选项。
- **协议深入**：按需查阅 [HTTP 指南](http.md)、[gRPC 指南](grpc.md) 与 [流式通信专题](streaming.md)。
- **生产治理**：阅读 [错误处理与元数据](errors-and-metadata.md)、[中间件与 OTel 追踪](middleware-and-otel.md)、[服务发现与负载均衡](discovery-and-selector.md) 以及 [App 生命周期与 go-kratos 互通](app-and-interop.md)。
