# HTTP 客户端与服务端指南

`kratos.transport.http` 提供了完整的异步 HTTP Client（基于 `httpx.AsyncClient`）与 ASGI 3.0 HTTP Server（内置 Google HTTP 路由引擎与 `uvicorn` 托管）。

---

## 一、HTTP Client (`http.Client`)

### 1. 创建与生命周期管理

推荐使用 `async with` 上下文管理器，自动初始化服务发现 Watcher 并在退出时回收连接池：

```python
from kratos import middleware
from kratos.transport import http

async with http.Client(
    "http://127.0.0.1:8000",          # 支持 http://、https://、127.0.0.1:8000、kubernetes://svc.ns:http 或 discovery:///svc
    timeout=3.0,                      # 默认超时（秒）
    user_agent="my-py-service/1.0",
    middlewares=[
        middleware.recovery.client(),
        middleware.logging.client(),
        middleware.metadata.client(),
        middleware.circuitbreaker.client(),
    ],
    http2=False,                      # 启用 HTTP/2 需安装 httpx[http2]
) as client:
    svc = greeter_pb2_http.GreeterHTTPClient(client)
    reply = await svc.say_hello(greeter_pb2.HelloRequest(name="kratos"))
```

如果需要在依赖注入容器或 FastAPI lifespan 中手动管理生命周期，可使用工厂函数 `await http.new_client(...)` 并在关闭时调用 `await client.close()`。

### 2. 单次调用选项（关键字参数 & `CallOption`）

生成客户端的每个方法均同时支持 **Python 关键字参数**与 **`CallOption`**：

```python
from kratos import transport
from kratos.selector import filter as node_filter
from kratos.transport import http

reply_headers = transport.Header()

reply = await svc.say_hello(
    greeter_pb2.HelloRequest(name="kratos"),
    http.HeaderOut(reply_headers),                           # 捕获服务端响应 Header
    http.Accept("application/protojson"),                    # 指定期望的响应编码
    http.WithCallNodeFilters(node_filter.version("canary")), # 本次调用灰度路由
    timeout=1.5,                                             # 覆盖单次超时
    headers={"X-Custom-Token": "abc"},                       # 自定义 HTTP Header
    metadata={"x-md-global-tenant": "syvol"},                # 附加单次 Kratos Metadata
)

print("响应 Header:", reply_headers.get("x-trace-id"))
```

### 3. 直接使用 `client.invoke`（无 Proto 生成桩场景）

即使尚未生成桩代码，也可以直接通过 `invoke` 调用任意 Kratos HTTP 接口（支持 Protobuf 消息或普通 `dict`）：

```python
# 使用 Protobuf 消息
reply = await client.invoke(
    "GET",
    "/v1/items/42?tags=a&tags=b",
    None,
    item_pb2.GetItemReply,
    http.Operation("/shop.v1.Shop/GetItem"),
)

# 使用普通 dict
data = await client.invoke("POST", "/v1/echo", {"hello": "world"}, dict)
```

### 4. `google.api.HttpBody` 二进制文件传输

当 `.proto` 的请求、响应或 `body` 字段类型为 `google.api.HttpBody` 时，客户端会自动透传 `content_type` 与原始字节流 `data`，不走 JSON 序列化：

```python
from google.api import httpbody_pb2

# 下载二进制
blob = await svc.download_blob(pb2.DownloadBlobRequest(id="avatar-1"))
print(blob.content_type, len(blob.data))  # e.g. image/png 12048

# 上传二进制
resp = await svc.upload_blob(
    pb2.UploadBlobRequest(
        id="avatar-1",
        body=httpbody_pb2.HttpBody(content_type="image/png", data=raw_png_bytes),
    )
)
```

---

## 二、HTTP Server (`http.Server`)

### 1. 创建与挂载 Proto 路由

```python
from kratos import middleware
from kratos.transport import http
from helloworld.v1 import greeter_pb2_http

srv = http.Server(
    address="0.0.0.0:8000",
    timeout=2.0,                      # Unary 请求超时（SSE/WebSocket 自动剥离超时）
    strict_slash=True,                # /path 与 /path/ 兼容匹配
    path_prefix="",                   # 可选全局路径前缀，如 "/api"
    middlewares=[
        middleware.recovery.server(),
        middleware.logging.server(),
        middleware.metadata.server(),
        middleware.ratelimit.server(),
    ],
)

# 针对指定服务或单个 Operation 精细化挂载中间件
srv.use("/helloworld.v1.Greeter/*", my_auth_middleware)

# 注册生成的 HTTP 路由（含 additional_bindings）
greeter_pb2_http.register_greeter_http_server(srv, GreeterService())
```

### 2. 手写自定义路由与 `http.Context`

除了 Protobuf 生成路由，你还可以像 `go-kratos` 一样使用 `srv.route()` / `router.group()` 手写任意 REST / Webhook / 健康检查路由：

```python
r = srv.route("/custom")

async def health_handler(ctx: http.Context) -> None:
    await ctx.json(200, {"status": "ok", "path": ctx.path})

async def upload_handler(ctx: http.Context) -> None:
    item_id = ctx.var("id")
    raw_body = await ctx.read_body()
    ctx.reply_header.set("X-Item-Id", item_id)
    await ctx.blob(200, "application/octet-stream", raw_body)

r.get("/healthz", health_handler)
r.post("/files/{id}", upload_handler)
```

`http.Server` 的路由编译器完整支持 Google HTTP 路径模板语法：

- 普通参数：`/v1/items/{id}`
- 嵌套点分 Proto 字段：`/v1/users/{user.id}`
- 通配符子路径：`/v1/books/{name=shelves/*/books/*}` 与 `/v1/files/{filepath=**}`
- 自动区分 **404 Not Found** 与 **405 Method Not Allowed**，并按客户端 `Accept` 头编码为标准 Kratos `Status` JSON。

### 3. ASGI 3.0 生态集成与零端口单测

`http.Server` 本身就是一个标准的 **ASGI 3.0 Application**（实现了 `async def __call__(scope, receive, send)`）。这带来两个极佳特性：

=== "零端口单元测试 (`httpx.ASGITransport`)"

    无需启动真实 TCP 端口或 `uvicorn`，直接在内存中将 `http.Client` 与 `http.Server` 接在一起做毫秒级集成测试：

    ```python
    import httpx
    from kratos.transport import http

    srv = http.Server()
    greeter_pb2_http.register_greeter_http_server(srv, GreeterService())

    async with http.Client(
        "http://testserver",
        httpx_transport=httpx.ASGITransport(app=srv),
    ) as client:
        greeter = greeter_pb2_http.GreeterHTTPClient(client)
        rep = await greeter.say_hello(greeter_pb2.HelloRequest(name="test"))
        assert "test" in rep.message
    ```

=== "使用 ASGI Filter 或挂载到 FastAPI"

    ```python
    # 1. 编写 ASGI Filter（类似 go-kratos 的 http.FilterFunc，适用于 CORS 等场景）
    def cors_filter(app: http.ASGIApp) -> http.ASGIApp:
        async def _wrapped(scope, receive, send):
            async def _send_with_cors(message):
                if message["type"] == "http.response.start":
                    headers = list(message.get("headers", []))
                    headers.append((b"access-control-allow-origin", b"*"))
                    message = {**message, "headers": headers}
                await send(message)
            await app(scope, receive, _send_with_cors)
        return _wrapped

    srv = http.Server(address="0.0.0.0:8000", filters=[cors_filter])

    # 2. 或者直接挂载到已有的 FastAPI / Starlette 应用
    # fastapi_app.mount("/rpc", srv)
    ```
