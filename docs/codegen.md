# Protobuf 与代码生成

`kratos-py` 内置了两个纯 Python 实现的 `protoc` 插件，通过 `[project.scripts]` 随包自动安装到虚拟环境的 `bin/` 目录中：

- **`protoc-gen-py-http`**：解析 `google.api.http` 选项，生成强类型 `*_pb2_http.py`（包含 `OPERATION_*` 常量、`<Svc>HTTPServer` 协议、`register_<svc>_http_server` 路由注册函数及 `<Svc>HTTPClient` 异步客户端）。
- **`protoc-gen-py-errors`**：解析 `errors.default_code`（扩展号 `1108`）与 `errors.code`（扩展号 `1109`），生成 `*_pb2_errors.py`（包含 `is_*` 错误判断函数与 `error_*` 错误构造函数）。

---

## 两种生成方式对比

=== "使用 `grpc_tools.protoc`（推荐，纯 Python 零外部二进制）"

    ```bash
    #!/usr/bin/env bash
    set -euo pipefail

    KRATOS_PROTO_DIR=$(uv run python -c "import kratos, pathlib; print(pathlib.Path(kratos.__file__).parent)")
    GOOGLE_API_DIR=$(uv run python -c "import google.api, pathlib; print(pathlib.Path(next(iter(google.api.__path__))).parent.parent)")

    uv run python -m grpc_tools.protoc \
      -I ./api \
      -I "$KRATOS_PROTO_DIR" \
      -I "$GOOGLE_API_DIR" \
      --python_out=./gen \
      --pyi_out=./gen \
      --grpc_python_out=./gen \
      --py-http_out=./gen \
      --py-errors_out=./gen \
      errors/errors.proto \
      helloworld/v1/error_reason.proto \
      helloworld/v1/greeter.proto
    ```

    !!! note "为什么需要一并编译 `errors/errors.proto`？"
        `protoc --python_out` 在编译包含 `import "errors/errors.proto";` 的 `error_reason.proto` 时，会在 `error_reason_pb2.py` 中生成 `from errors import errors_pb2`。
        `kratos-py` 内部编译的 `kratos/errors/errors_pb2.py` 使用的也是规范路径 `errors/errors.proto`，因此 Protobuf 的 `DescriptorPool` 会自动去重，**不会**产生 `duplicate symbol` 冲突。

=== "使用 `buf` (`buf.gen.yaml`)"

    如果你的团队使用 [Buf](https://buf.build/) 统一管理 Go / Python / TS 多语言 Proto 仓库，在 `buf.gen.yaml` 中直接指向虚拟环境中的插件即可：

    ```yaml
    version: v2
    plugins:
      - remote: buf.build/protocolbuffers/python
        out: gen
      - remote: buf.build/protocolbuffers/pyi
        out: gen
      - remote: buf.build/grpc/python
        out: gen
      - local: [".venv/bin/protoc-gen-py-http"]
        out: gen
        opt:
          - omitempty=true
      - local: [".venv/bin/protoc-gen-py-errors"]
        out: gen
    ```

    执行：

    ```bash
    buf generate
    ```

---

## `protoc-gen-py-http` 详解

### 插件参数（`--py-http_opt`）

与 `go-kratos` 的 `protoc-gen-go-http` 完全一致：

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `omitempty` | `true` | 为 `true` 时仅对声明了 `option (google.api.http)` 的方法生成 HTTP 代码；设为 `false` 时，未声明 `google.api.http` 的 Unary 方法会自动生成 `POST <omitempty_prefix>/<pkg.Service>/<Method>` 路由（`body: "*"`）。 |
| `omitempty_prefix` | `""` | 当 `omitempty=false` 或 `HttpRule` 路径为空时的默认路径前缀，例如 `/api`。 |

示例：

```bash
--py-http_opt=omitempty=false,omitempty_prefix=/api
```

### `google.api.http` 映射规则一览

| Proto 规则 | HTTP Client 行为 | HTTP Server 行为 |
| :--- | :--- | :--- |
| `get: "/v1/items/{id}"`（无 `body`） | 替换 `{id}`，其余非空字段编入 Query String | `bind_query` + `bind_vars` |
| `post: "/v1/items"` + `body: "*"` | 替换路径变量；若存在 `FieldMask` 则追加 `?updateMask=...`；整个请求体编码为 `protojson` | `bind(in_msg)` + `bind_vars` |
| `patch: "/v1/items/{id}"` + `body: "item"` | 替换 `{id}`，排除 `item` 及 `item.*` 后将剩余字段编入 Query，请求体仅编码 `req.item` | `bind(in_msg.item)` + `bind_query` + `bind_vars` |
| `response_body: "item"` | 响应体直接反序列化为 `Item`，自动封装回外层 `Reply.item` | 仅将 `reply.item` 编码为响应体 |
| `additional_bindings { ... }` | Client 始终使用主规则（与 `go-kratos` `MethodSets` 一致） | Server 为**所有** `additional_bindings` 及主规则注册路由 |
| `google.api.HttpBody`（请求或响应） | 请求直接发 `body.data` 与 `body.content_type`；响应直接还原 `HttpBody` | `bind` 接收原始字节；响应通过 `ctx.blob(200, ct, data)` 直出 |
| `returns (stream Reply)` | 使用 **SSE**（`Accept: text/event-stream`） | 注册流式路由，使用 `SSEServerStream` |
| `rpc M(stream Req) returns (...)` | 使用 **WebSocket**（Lazy Open，首次 `send()` 构造 Path/Query） | 统一注册 `GET` 升级路由，使用 `WebSocketServerStream` |

### 命名约定（Pythonic + 跨协议兼容）

`protoc-gen-py-http` 生成的代码同时兼顾 PEP-8 风格与原生 `grpcio-tools` 兼容性：

- **Operation 常量**：同时导出 `OPERATION_GREETER_SAY_HELLO` 与别名 `OperationGreeterSayHello`，值均为 `"/helloworld.v1.Greeter/SayHello"`。
- **HTTP Client 方法**：主方法采用 `snake_case`（如 `await client.say_hello(req)`），同时提供 `PascalCase` 别名（`await client.SayHello(req)`）。
- **HTTP Server 实现**：`register_<svc>_http_server` 在分发时自动按 `snake_case` → `PascalCase` 顺序查找方法，因此你可以只写一套实现同时挂载到 HTTP Server 与 gRPC Server！

---

## `protoc-gen-py-errors` 详解

给定如下 `.proto`：

```protobuf
enum ErrorReason {
  option (errors.default_code) = 500;

  USER_NOT_FOUND = 0 [(errors.code) = 404];
  INVALID_TOKEN = 1 [(errors.code) = 401];
  INTERNAL_DB = 2; // 继承 default_code = 500
}
```

生成的 `*_pb2_errors.py` 包含：

```python
def is_user_not_found(err: BaseException | None) -> bool:
    if err is None:
        return False
    e = errors.from_error(err)
    return e is not None and e.reason == 'USER_NOT_FOUND' and e.code == 404

def error_user_not_found(message: str = "", *args: Any) -> errors.Error:
    msg = message % args if args else message
    return errors.new(404, 'USER_NOT_FOUND', msg)

IsUserNotFound = is_user_not_found
ErrorUserNotFound = error_user_not_found
```

!!! warning "关于 `reason` 字符串与 `go-kratos` 的对齐"
    在 `go-kratos` 中，`ErrorReason_USER_NOT_FOUND.String()` 对应的值是纯枚举值名称 `"USER_NOT_FOUND"`（不含枚举类型前缀）。`protoc-gen-py-errors` 生成的 `reason` 与此完全一致，确保 Go 和 Python 双方用 `IsUserNotFound` / `is_user_not_found` 能够精准互认。
