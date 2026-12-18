# 5 分钟快速上手

本教程带你从零创建一个完整的异步微服务项目：

1. 使用 `.proto` 定义接口与业务错误码；
2. 一条命令生成 Protobuf、gRPC、HTTP（Client & Server）与 Error 辅助代码；
3. 启动同时监听 **HTTP (`:8000`)** 和 **gRPC (`:9000`)** 的双协议服务端；
4. 分别通过 `GreeterHTTPClient`、原生 `GreeterStub` 以及 `curl` 完成调用，并验证中文 Metadata 透传与结构化业务错误捕获。

---

## 1. 初始化项目

```bash
mkdir helloworld-py && cd helloworld-py
uv init --python 3.12
uv add "kratos-py[all] @ git+https://github.com/syvol/kratos-py.git"
mkdir -p api/helloworld/v1 gen
```

---

## 2. 编写 Proto 契约

### 业务错误码：`api/helloworld/v1/error_reason.proto`

```protobuf
syntax = "proto3";

package helloworld.v1;

import "errors/errors.proto";

enum ErrorReason {
  option (errors.default_code) = 500;

  GREETER_UNSPECIFIED = 0;
  USER_NOT_FOUND = 1 [(errors.code) = 404];
  INVALID_NAME = 2 [(errors.code) = 400];
}
```

### 服务定义：`api/helloworld/v1/greeter.proto`

```protobuf
syntax = "proto3";

package helloworld.v1;

import "google/api/annotations.proto";

service Greeter {
  rpc SayHello (HelloRequest) returns (HelloReply) {
    option (google.api.http) = {
      get: "/helloworld/{name}"
      additional_bindings {
        post: "/helloworld"
        body: "*"
      }
    };
  }
}

message HelloRequest {
  string name = 1;
  bool formal = 2;
}

message HelloReply {
  string message = 1;
}
```

---

## 3. 生成 Python 代码

`kratos-py` 内置了 `errors/errors.proto`，`googleapis-common-protos` 内置了 `google/api/annotations.proto`，无需手动下载 `third_party` 文件。执行下面脚本即可一键生成全部代码：

```bash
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

touch gen/errors/__init__.py gen/helloworld/__init__.py gen/helloworld/v1/__init__.py
```

!!! tip "生成产物一览"
    - `gen/helloworld/v1/greeter_pb2.py` & `.pyi`：Protobuf 消息类与类型桩
    - `gen/helloworld/v1/greeter_pb2_grpc.py`：标准 gRPC `GreeterStub` 与 `GreeterServicer`
    - `gen/helloworld/v1/greeter_pb2_http.py`：`GreeterHTTPServer`、`register_greeter_http_server` 与 `GreeterHTTPClient`
    - `gen/helloworld/v1/error_reason_pb2_errors.py`：`error_user_not_found`、`is_user_not_found` 等强类型错误函数

---

## 4. 实现双协议服务端 (`server.py`)

只需编写**一套业务实现**，即可同时注册到 `http.Server` 和 `grpc.Server`，交由 `kratos.App` 统一托管启动与优雅退出：

```python
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "gen"))

import kratos
from kratos import metadata, middleware
from kratos.transport import grpc as kgrpc, http
from helloworld.v1 import (
    error_reason_pb2_errors as err_reason,
    greeter_pb2,
    greeter_pb2_grpc,
    greeter_pb2_http,
)


class GreeterService(greeter_pb2_grpc.GreeterServicer):
    async def say_hello(self, req: greeter_pb2.HelloRequest) -> greeter_pb2.HelloReply:
        if req.name == "error":
            raise err_reason.error_user_not_found("user %s not found", req.name).with_metadata(
                {"target": req.name}
            )
        if not req.name:
            raise err_reason.error_invalid_name("name must not be empty")

        # 通过 contextvars 读取由 middleware.metadata.server() 解码的元数据
        md = metadata.from_server_context()
        caller = md.get("x-md-global-user") if md else "anonymous"
        prefix = "Dear" if req.formal else "Hello"
        return greeter_pb2.HelloReply(message=f"{prefix}, {req.name}! (caller={caller})")

    # 兼容原生 grpcio-tools 方法名
    async def SayHello(self, request, context):
        return await self.say_hello(request)


async def main() -> None:
    svc = GreeterService()

    # 1. HTTP Server (ASGI 3.0 + uvicorn)
    http_srv = http.Server(
        address="0.0.0.0:8000",
        timeout=3.0,
        middlewares=[
            middleware.recovery.server(),
            middleware.logging.server(),
            middleware.metadata.server(),
            middleware.ratelimit.server(),
        ],
    )
    greeter_pb2_http.register_greeter_http_server(http_srv, svc)

    # 2. gRPC Server (内置 Health & Reflection)
    grpc_srv = kgrpc.Server(
        address="0.0.0.0:9000",
        timeout=3.0,
        middlewares=[
            middleware.recovery.server(),
            middleware.logging.server(),
            middleware.metadata.server(),
        ],
    )
    greeter_pb2_grpc.add_GreeterServicer_to_server(svc, grpc_srv)

    # 3. kratos.App 统一生命周期管理
    app = kratos.App(
        name="helloworld",
        version="v1.0.0",
        servers=[http_srv, grpc_srv],
        after_start=[lambda: print("Server ready: HTTP :8000 | gRPC :9000")],
    )
    await app.run()


if __name__ == "__main__":
    asyncio.run(main())
```

启动服务端：

```bash
uv run python server.py
```

---

## 5. 调用验证 (`client.py` & `curl`)

新建 `client.py`，同时演示 **HTTP Client** 与 **gRPC Client** 调用：

```python
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "gen"))

from kratos import errors, metadata, middleware
from kratos.transport import grpc as kgrpc, http
from helloworld.v1 import (
    error_reason_pb2_errors as err_reason,
    greeter_pb2,
    greeter_pb2_grpc,
    greeter_pb2_http,
)


async def main() -> None:
    # --- 1. HTTP Client ---
    async with http.Client(
        "http://127.0.0.1:8000",
        middlewares=[
            middleware.logging.client(),
            middleware.metadata.client(),
            middleware.circuitbreaker.client(),
        ],
    ) as http_cli:
        greeter = greeter_pb2_http.GreeterHTTPClient(http_cli)

        # 携带中文全局元数据（自动 PathEscape 编码）
        with metadata.append_to_client_context("x-md-global-user", "张三"):
            rep = await greeter.say_hello(greeter_pb2.HelloRequest(name="kratos", formal=True))
            print("HTTP Reply:", rep.message)

        # 捕获结构化业务错误
        try:
            await greeter.say_hello(greeter_pb2.HelloRequest(name="error"))
        except errors.Error as err:
            if err_reason.is_user_not_found(err):
                print("HTTP 业务错误:", err.code, err.reason, err.message, err.metadata)

    # --- 2. gRPC Client（直接传入标准 GreeterStub）---
    async with kgrpc.ClientChannel(
        "127.0.0.1:9000",
        middlewares=[middleware.metadata.client()],
    ) as ch:
        stub = greeter_pb2_grpc.GreeterStub(ch)

        with metadata.append_to_client_context("x-md-global-user", "李四"):
            rep = await stub.SayHello(greeter_pb2.HelloRequest(name="kratos"))
            print("gRPC Reply:", rep.message)

        try:
            await stub.SayHello(greeter_pb2.HelloRequest(name="error"))
        except errors.Error as err:
            if err_reason.is_user_not_found(err):
                print("gRPC 业务错误:", err.code, err.reason, err.message, err.metadata)


if __name__ == "__main__":
    asyncio.run(main())
```

在另一个终端运行客户端或直接使用 `curl` 测试：

=== "运行 Python Client"

    ```bash
    uv run python client.py
    ```

    预期输出：

    ```text
    HTTP Reply: Dear, kratos! (caller=张三)
    HTTP 业务错误: 404 USER_NOT_FOUND user error not found {'target': 'error'}
    gRPC Reply: Hello, kratos! (caller=李四)
    gRPC 业务错误: 404 USER_NOT_FOUND user error not found {'target': 'error'}
    ```

=== "使用 curl 验证 HTTP 与 additional_bindings"

    ```bash
    # 主规则 GET + Query 参数
    curl "http://127.0.0.1:8000/helloworld/kratos?formal=true"
    # {"message": "Dear, kratos! (caller=anonymous)"}

    # additional_bindings POST JSON
    curl -X POST http://127.0.0.1:8000/helloworld \
      -H "Content-Type: application/json" \
      -d '{"name":"kratos","formal":false}'
    # {"message": "Hello, kratos! (caller=anonymous)"}

    # 触发 404 结构化错误
    curl -i http://127.0.0.1:8000/helloworld/error
    # HTTP/1.1 404 Not Found
    # {"code": 404, "reason": "USER_NOT_FOUND", "message": "user error not found", "metadata": {"target": "error"}}
    ```

---

## 下一步

- 了解 `protoc-gen-py-http` 与 `buf` 的全部高级配置：[Protobuf 与代码生成](codegen.md)
- 深入学习 SSE 与 WebSocket 流式接口：[流式通信指南](streaming.md)
