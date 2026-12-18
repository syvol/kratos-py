# gRPC 客户端与服务端指南

`kratos.transport.grpc` 基于 `grpc.aio` 构建，既保持了对原生 `grpcio-tools` 生成代码的 100% 兼容性，又补齐了 Python `grpcio` 缺失的客户端服务发现、负载均衡、统一中间件与 Kratos 错误自动转换能力。

---

## 一、gRPC Client (`grpc.ClientChannel`)

### 为什么需要 `ClientChannel`？

Go 语言的 `grpc-go` 开放了纯 Go 的 `resolver.Builder` 与 `balancer.Builder`，因此 `go-kratos` 可以把 `discovery:///` 解析器和 `selector` 均衡器直接插进 `grpc.ClientConn`。而 Python `grpcio` 底层是 C-Core，未向 Python 层开放自定义 Resolver / Picker 注册接口。

`kratos-py` 的 `ClientChannel` 完整实现了 `grpc.aio.Channel` 的鸭子类型接口（`unary_unary`、`unary_stream`、`stream_unary`、`stream_stream`、`close` 等），因此：

- **标准 `*_pb2_grpc.py` 生成的 `Stub` 无需任何修改**即可直接传入 `ClientChannel`；
- 当 `endpoint` 为 `kubernetes://service.namespace:grpc` 或 `discovery:///service-name` 时，内部自动维护按节点地址缓存的 **`SubChannelPool`**，通过 `Resolver` + `Selector` 选出目标节点，并在每次 RPC 结束后通过 `DoneFunc` 回传延迟与错误给 `P2C/EWMA`。

### 1. 直连与服务发现模式

=== "直连模式"

    ```python
    from kratos import metadata, middleware
    from kratos.transport import grpc as kgrpc
    from helloworld.v1 import greeter_pb2, greeter_pb2_grpc

    async with kgrpc.ClientChannel(
        "127.0.0.1:9000",              # 也支持 "grpc://127.0.0.1:9000" / "grpcs://host:443"
        timeout=2.0,
        middlewares=[
            middleware.logging.client(),
            middleware.metadata.client(),
            middleware.circuitbreaker.client(),
        ],
        stream_middlewares=[
            middleware.metadata.client(),
        ],
    ) as ch:
        stub = greeter_pb2_grpc.GreeterStub(ch)
        with metadata.append_to_client_context("x-md-global-uid", "1001"):
            rep = await stub.SayHello(greeter_pb2.HelloRequest(name="kratos"))
            print(rep.message)
    ```

=== "服务发现 + 负载均衡模式"

    ```python
    from kratos import middleware, registry
    from kratos.selector import filter as node_filter, p2c
    from kratos.transport import grpc as kgrpc

    ch = await kgrpc.new_client(
        "discovery:///helloworld",
        discovery=my_discovery,
        block=True,                                # 等待首次拉取到有效节点列表后再返回
        subset_size=25,                            # 一致性哈希子集大小
        selector_builder=p2c.new_builder(),        # P2C + EWMA 动态负载均衡
        node_filters=[node_filter.version("v2")],  # 仅路由到 v2 版本实例
        middlewares=[middleware.metadata.client()],
    )
    try:
        stub = greeter_pb2_grpc.GreeterStub(ch)
        rep = await stub.SayHello(greeter_pb2.HelloRequest(name="kratos"))
    finally:
        await ch.close()
    ```

### 2. 自动错误转换

通过 `ClientChannel` 发出的所有 gRPC 调用，遇到服务端返回的 `grpc.RpcError` 时会自动通过 `errors.from_error()` 解析其中的 `google.rpc.Status` + `google.rpc.ErrorInfo`，直接向调用方抛出 `kratos.errors.Error`：

```python
from kratos import errors
from helloworld.v1 import error_reason_pb2_errors as err_reason

try:
    await stub.SayHello(greeter_pb2.HelloRequest(name="missing"))
except errors.Error as err:
    if err_reason.is_user_not_found(err):
        print(err.code, err.reason, err.message, err.metadata)
```

---

## 二、gRPC Server (`grpc.Server`)

### 1. 注册 Servicer 与统一错误处理

`kratos.transport.grpc.Server` 封装了 `grpc.aio.Server` 并内置 `_KratosServerInterceptor`：

- 可以**直接将 `srv` 传入**标准 `pb2_grpc.add_<Svc>Servicer_to_server(servicer, srv)`，无需手动获取内部 `grpc_server`，且会自动记录服务全限定名供 gRPC Reflection 使用；
- 在业务代码中**直接 `raise errors.Error(...)`**（无需手动调用 `context.abort_with_status`），拦截器会自动将其打包为 `google.rpc.Status` + `google.rpc.ErrorInfo` 返回给客户端；
- 同时支持 `yield` 风格与 `await context.write(...)` 风格的流式 Servicer，并保证 `middleware.metadata.server()`、`logging`、`recovery` 与 OTel Span 在整个流生命周期内持续生效。

```python
import grpc.aio
from kratos import errors, metadata, middleware, transport
from kratos.transport import grpc as kgrpc
from helloworld.v1 import (
    error_reason_pb2_errors as err_reason,
    greeter_pb2,
    greeter_pb2_grpc,
)


class GreeterServicer(greeter_pb2_grpc.GreeterServicer):
    async def SayHello(
        self,
        request: greeter_pb2.HelloRequest,
        context: grpc.aio.ServicerContext,
    ) -> greeter_pb2.HelloReply:
        if request.name == "404":
            raise err_reason.error_user_not_found("user missing").with_metadata({"name": "404"})

        # 读取上游透传的 metadata
        md = metadata.from_server_context()
        caller = md.get("x-md-global-user") if md else ""

        # 通过统一 Transport 写入响应 Header（自动以 gRPC Initial Metadata 下发）
        tr = transport.from_server_context()
        if tr is not None:
            tr.reply_header.set("x-server-version", "v1")

        return greeter_pb2.HelloReply(message=f"Hello {request.name} from {caller}")


srv = kgrpc.Server(
    address="0.0.0.0:9000",
    timeout=2.0,
    middlewares=[
        middleware.recovery.server(),
        middleware.logging.server(),
        middleware.metadata.server(),
    ],
    stream_middlewares=[
        middleware.recovery.server(),
        middleware.metadata.server(),
    ],
)

# 按 Operation 挂载局部中间件
srv.use("/helloworld.v1.Greeter/SayHello", my_custom_mw)

# 直接传入 srv 完成注册
greeter_pb2_grpc.add_GreeterServicer_to_server(GreeterServicer(), srv)
```

### 2. 内置 Health 检查与 Server Reflection

与 `go-kratos` 一致，`grpc.Server` 默认自动启用两项生产运维能力（需安装 `kratos-py[grpc]`）：

1. **标准 gRPC 健康检查（`grpc.health.v1.Health`）**：
   - `start()` 时自动将整体服务 `""` 及所有已注册服务标记为 `SERVING`；
   - `stop()` 时自动调用 `enter_graceful_shutdown()` 切为 `NOT_SERVING`，方便 K8s / 负载均衡器摘流。
   - 如需自定义健康检查逻辑，传入 `custom_health=True` 关闭默认实现。
2. **标准 gRPC 反射（`grpc.reflection.v1alpha`）**：
   - 自动暴露所有已注册的服务描述符，可直接使用 `grpcurl` 调试：

```bash
# 查看已注册服务列表
grpcurl -plaintext 127.0.0.1:9000 list

# 健康检查
grpcurl -plaintext 127.0.0.1:9000 grpc.health.v1.Health/Check

# 直接调试接口
grpcurl -plaintext -d '{"name": "kratos"}' 127.0.0.1:9000 helloworld.v1.Greeter/SayHello
```

如需在生产环境关闭反射，传入 `disable_reflection=True` 即可。
