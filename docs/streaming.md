# 流式通信（SSE / WebSocket / gRPC Stream）

Python 微服务大量应用于 AI / LLM 流式生成、实时音频/指标上报与双向对话场景。`kratos-py` 完整对齐 **`go-kratos` v3** 的统一流式协议规范：同一份 `.proto` 流式 RPC 定义，在 gRPC 上走原生 HTTP/2 Stream，在 HTTP 上自动映射为 **SSE**（服务端流）与 **WebSocket**（客户端流 & 双向流）。

---

## Proto 定义示例

```protobuf
syntax = "proto3";

package chat.v1;

import "google/api/annotations.proto";

service ChatService {
  // 1. 服务端流 -> HTTP SSE (text/event-stream) / gRPC UnaryStream
  rpc StreamCompletion (CompletionRequest) returns (stream CompletionChunk) {
    option (google.api.http) = {
      post: "/v1/completions/{model}"
      body: "*"
    };
  }

  // 2. 客户端流 -> HTTP WebSocket (支持具名 body 子字段) / gRPC StreamUnary
  rpc UploadMetrics (stream UploadMetricsRequest) returns (UploadMetricsReply) {
    option (google.api.http) = {
      post: "/v1/metrics/{source}"
      body: "point"
    };
  }

  // 3. 双向流 -> HTTP WebSocket / gRPC StreamStream
  rpc LiveChat (stream ChatMessage) returns (stream ChatMessage) {
    option (google.api.http) = {
      get: "/v1/chat/{room}"
    };
  }
}

message CompletionRequest {
  string model = 1;
  string prompt = 2;
}

message CompletionChunk {
  int32 seq = 1;
  string delta = 2;
}

message MetricPoint {
  string name = 1;
  double value = 2;
}

message UploadMetricsRequest {
  string source = 1;
  bool dry_run = 2;
  MetricPoint point = 3;
}

message UploadMetricsReply {
  int32 count = 1;
  double total = 2;
}

message ChatMessage {
  string room = 1;
  string text = 2;
}
```

---

## 一、HTTP 服务端流（SSE）

### 服务端实现（支持两种写法）

`protoc-gen-py-http` 生成的路由分发器会自动检测服务方法是否为异步生成器函数，因此以下两种写法均原生支持：

=== "Pythonic `async def ...: yield` 写法（推荐）"

    ```python
    from collections.abc import AsyncIterator
    from kratos import errors

    class ChatService:
        async def stream_completion(
            self,
            req: chat_pb2.CompletionRequest,
        ) -> AsyncIterator[chat_pb2.CompletionChunk]:
            if not req.prompt:
                # 首包发送前抛出的错误会返回标准非 200 HTTP 状态码（如 400）
                raise errors.bad_request("EMPTY_PROMPT", "prompt is required")

            for i, token in enumerate(["你好", "，", "Kratos", "!"], start=1):
                yield chat_pb2.CompletionChunk(seq=i, delta=token)

            # 如果在已发出若干事件后抛出异常，服务端会自动发送一条
            # `event: error\ndata: {...Status JSON...}\n\n`
    ```

=== "类 `go-kratos` `(req, stream)` 显式发送写法"

    ```python
    from kratos.transport import http

    class ChatService:
        async def stream_completion(
            self,
            req: chat_pb2.CompletionRequest,
            stream: http.SSEServerStream[chat_pb2.CompletionChunk],
        ) -> None:
            stream.set_header({"x-model": req.model})
            for i, token in enumerate(["Hello", " ", "World"], start=1):
                await stream.send(chat_pb2.CompletionChunk(seq=i, delta=token))
    ```

### 客户端消费 SSE

```python
async with http.Client("http://127.0.0.1:8000") as client:
    chat = chat_pb2_http.ChatServiceHTTPClient(client)

    async with await chat.stream_completion(
        chat_pb2.CompletionRequest(model="gpt-demo", prompt="hi")
    ) as stream:
        async for chunk in stream:
            print(chunk.seq, chunk.delta, end="", flush=True)
```

!!! tip "SSE 流式错误处理"
    - 如果服务端在发送第一个 SSE 事件前报错，客户端在 `await chat.stream_completion(...)` 阶段就会直接抛出 `kratos.errors.Error`。
    - 如果服务端在流推送中途报错，服务端会发出 `event: error` 帧，客户端在 `async for` 或 `await stream.recv()` 时会自动还原并抛出对应的 `kratos.errors.Error`。

---

## 二、HTTP 客户端流与双向流（WebSocket）

在 `go-kratos` v3 中，HTTP 客户端流与双向流统一复用同一 HTTP 端口上的 WebSocket 升级握手（始终以 `GET` 注册路由），并使用 ASCII Record Separator（`\x1e`）作为控制帧前缀：

- **`\x1eend`**：客户端半关闭发送端（`close_send()`）或服务端正常结束流；
- **`\x1eerror:<payload>`**：服务端传递结构化错误，客户端自动解码为 `kratos.errors.Error` 抛出。

### 1. 客户端流（含具名 `body: "point"` 子字段）

对于 `body: "point"` 的客户端流，`kratos-py` 完全复刻了 `go-kratos` 的 **Lazy Open** 机制：

- 调用 `stream = await chat.upload_metrics()` 时不会立即建立连接；
- 首次 `await stream.send(first_msg)` 时，客户端从首帧提取 `source` 填充路径 `/v1/metrics/{source}`，排除 `point` 后将 `dryRun=true` 拼到 Query，发起 WebSocket 握手，然后每帧仅发送 `req.point`；
- 服务端 `WebSocketServerStream.recv()` 解码每帧到 `req.point`，并自动把 URL 中的路径参数与 Query 参数重新绑定回每条 `UploadMetricsRequest`。

=== "服务端实现"

    ```python
    class ChatService:
        async def upload_metrics(
            self,
            stream: http.WebSocketServerStream[
                chat_pb2.UploadMetricsRequest,
                chat_pb2.UploadMetricsReply,
            ],
        ) -> chat_pb2.UploadMetricsReply:
            count = 0
            total = 0.0
            async for req in stream:
                count += 1
                total += req.point.value
            # 直接 return 回复（生成代码会自动调用 send_and_close），也可手动 await stream.send_and_close(...)
            return chat_pb2.UploadMetricsReply(count=count, total=total)
    ```

=== "客户端调用"

    ```python
    m_stream = await chat.upload_metrics()
    await m_stream.send(
        chat_pb2.UploadMetricsRequest(
            source="node-1",
            dry_run=True,
            point=chat_pb2.MetricPoint(name="cpu", value=42.5),
        )
    )
    await m_stream.send(
        chat_pb2.UploadMetricsRequest(
            source="node-1",
            dry_run=True,
            point=chat_pb2.MetricPoint(name="mem", value=57.5),
        )
    )
    reply = await m_stream.close_and_recv()
    print(reply.count, reply.total)  # 2 100.0
    ```

### 2. 双向流（LiveChat）

=== "服务端实现"

    ```python
    class ChatService:
        async def live_chat(
            self,
            stream: http.WebSocketServerStream[chat_pb2.ChatMessage, chat_pb2.ChatMessage],
        ) -> None:
            async for msg in stream:
                await stream.send(
                    chat_pb2.ChatMessage(room=msg.room, text=f"echo:{msg.text}")
                )
    ```

=== "客户端调用"

    ```python
    async with await chat.live_chat() as ws:
        await ws.send(chat_pb2.ChatMessage(room="lobby", text="ping"))
        reply = await ws.recv()
        print(reply.room, reply.text)  # lobby echo:ping

        await ws.close_send()          # 发送 \x1eend 通知服务端写入完毕
        assert await ws.recv() is None # 服务端正常关闭后返回 None
    ```

---

## 三、gRPC 原生流式调用

使用 `grpc.ClientChannel` 时，调用方式与标准 `grpc.aio` 完全一致：

```python
async with kgrpc.ClientChannel(
    "127.0.0.1:9000",
    stream_middlewares=[middleware.metadata.client()],
) as ch:
    stub = chat_pb2_grpc.ChatServiceStub(ch)

    # 1. Server-Streaming
    async for chunk in stub.StreamCompletion(
        chat_pb2.CompletionRequest(model="demo", prompt="hi")
    ):
        print(chunk.delta)

    # 2. Client-Streaming（支持传入 async generator，也支持 write()/done_writing()）
    async def metrics_iter():
        yield chat_pb2.UploadMetricsRequest(source="s1", point=chat_pb2.MetricPoint(name="a", value=1.0))
        yield chat_pb2.UploadMetricsRequest(source="s1", point=chat_pb2.MetricPoint(name="b", value=2.0))

    summary = await stub.UploadMetrics(metrics_iter())

    # 3. Bidi-Streaming
    call = stub.LiveChat()
    await call.write(chat_pb2.ChatMessage(room="r1", text="hello"))
    resp = await call.read()
    await call.done_writing()
```

!!! info "流式接口与超时控制"
    在 `http.Server` 中，通过 `protoc-gen-py-http` 注册的 SSE 与 WebSocket 路由自动标记为 `is_streaming=True`，**不会**被 Unary 默认的 `timeout=1.0` 中途强杀；同样，`grpc.Server` 仅对 Unary RPC 应用 `timeout`，流式 RPC 的生命周期由业务自身和客户端取消控制。
