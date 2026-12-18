# 中间件、熔断限流与 OTel 追踪

`kratos-py` 在 HTTP Client、gRPC Client、HTTP Server 与 gRPC Server 四个方向共享**完全一致的中间件签名**，遵循经典的洋葱模型：

```python
from collections.abc import Awaitable, Callable
from typing import Any

Handler = Callable[[Any], Awaitable[Any]]
Middleware = Callable[[Handler], Handler]
```

---

## 一、编写自定义中间件

通过 `transport.from_client_context()` 或 `transport.from_server_context()`，中间件无需关心底层是 HTTP 还是 gRPC，即可读取 `kind`、`operation`、`endpoint`、`request_header` 与 `reply_header`：

```python
import time
from typing import Any
from kratos import errors, middleware, transport


def auth_server_middleware(expected_token: str) -> middleware.Middleware:
    def _mw(handler: middleware.Handler) -> middleware.Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_server_context()
            if tr is not None:
                token = tr.request_header.get("authorization")
                if token != f"Bearer {expected_token}":
                    raise errors.unauthorized("UNAUTHORIZED", "invalid bearer token")
            start = time.monotonic()
            reply = await handler(req)
            if tr is not None:
                tr.reply_header.set("x-cost-ms", f"{(time.monotonic() - start) * 1000:.2f}")
            return reply

        return _inner

    return _mw
```

### 执行顺序说明

`middlewares=[mw1, mw2, mw3]` 的执行顺序为：

```text
mw1 (before) -> mw2 (before) -> mw3 (before) -> Handler -> mw3 (after) -> mw2 (after) -> mw1 (after)
```

建议把 `recovery` 放在最外层，`logging` / `otel` 放在中间，`metadata` / `ratelimit` / `circuitbreaker` 放在内层。

---

## 二、按 Operation 精细化挂载中间件

=== "服务端：`srv.use()`（基于 `Matcher`）"

    `http.Server` 和 `grpc.Server` 均支持通配符前缀与精确 Operation 匹配（最长前缀优先）：

    ```python
    # 对整个服务下的所有方法生效
    srv.use("/helloworld.v1.Greeter/*", auth_server_middleware("secret"))

    # 仅对单个方法生效（优先级高于通配符前缀）
    srv.use("/helloworld.v1.Greeter/SayHello", special_audit_mw)
    ```

=== "客户端 & 通用：`middleware.selector`"

    支持 `prefix`、`path`、`regex`（全串匹配）与自定义 `match(op)` 回调：

    ```python
    from kratos import middleware

    selective_mw = (
        middleware.selector.client(my_auth_client_mw)
        .prefix("/admin.v1.")
        .path("/helloworld.v1.Greeter/SayHello")
        .regex(r"/internal\.v1\..*/Write.*")
        .build()
    )
    ```

---

## 三、内置治理中间件

### 1. 异常兜底 (`middleware.recovery`)

将未预料的 Python 异常（如 `ZeroDivisionError`、`KeyError`）转换为 `Error(500, "RECOVERY", ...)` 并打印堆栈，避免底层异常直接暴露：

- 业务主动抛出的 `kratos.errors.Error` **原样透传**；
- `asyncio.CancelledError` **绝不吞掉**，保证协程取消语义正常生效。

```python
# 默认兜底
mw = middleware.recovery.server()

# 自定义异常处理回调
def custom_recover(req, exc: Exception) -> Exception:
    return errors.internal_server("CUSTOM_PANIC", f"failed: {exc}")

mw = middleware.recovery.server(handler=custom_recover)
```

### 2. 结构化日志与脱敏 (`middleware.logging`)

记录 `kind`、`component`（`http`/`grpc`）、`operation`、`req_args`、`code`、`reason`、`latency`（秒）。如果请求对象实现了 `Redacter` 协议的 `redact() -> str` 方法，日志会自动打印脱敏文本：

```python
import logging
from kratos import middleware

my_logger = logging.getLogger("my_app.rpc")
client_log_mw = middleware.logging.client(logger=my_logger)
server_log_mw = middleware.logging.server(logger=my_logger)
```

### 3. 客户端自适应熔断 (`middleware.circuitbreaker`)

内置对齐 `go-kratos` 的 **Google SRE 自适应熔断器**（按 `operation` 维度隔离计数，仅对 `500` / `503` / `504` 记为失败，熔断时本地直接抛出 `Error(503, "CIRCUITBREAKER", ...)`）：

```python
from kratos import middleware

cb_mw = middleware.circuitbreaker.client(
    breaker_factory=lambda: middleware.circuitbreaker.SREBreaker(
        failure_ratio=0.5,  # 失败率阈值
        request=20,         # 触发熔断的最小统计窗口请求数
        bucket=10,          # 滑动窗口分桶数
        window=3.0,         # 统计窗口（秒）
    )
)
```

### 4. 服务端限流 (`middleware.ratelimit`)

触发限流时返回 `Error(429, "RATELIMIT", "service unavailable due to rate limit exceeded")`：

=== "TokenBucketLimiter（固定速率令牌桶）"

    ```python
    from kratos import middleware

    rl_mw = middleware.ratelimit.server(
        limiter=middleware.ratelimit.TokenBucketLimiter(
            rate=100.0,   # 每秒补充 100 个令牌
            capacity=200, # 允许突发 200 并发
        )
    )
    ```

=== "BBRLimiter（自适应并发限流，默认）"

    ```python
    from kratos import middleware

    # 默认即使用 BBRLimiter；也可自定义窗口与 CPU 采样器
    rl_mw = middleware.ratelimit.server(
        limiter=middleware.ratelimit.BBRLimiter(
            window=1.0,
            bucket=10,
            cpu_threshold=800,  # 0..1000 刻度（80% CPU）
        )
    )
    ```

---

## 四、OpenTelemetry 分布式追踪 (`kratos.contrib.otel.tracing`)

安装 `kratos-py[otel]`（及对应的 OTel SDK / Exporter）即可在 HTTP 与 gRPC 间自动传递标准 **W3C `traceparent`** 上下文，实现跨语言（Python ↔ Go）全链路追踪：

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor

from kratos.contrib.otel import tracing as otel_tracing
from kratos.transport import http

# 1. 初始化全局 TracerProvider（生产环境可换为 OTLPSpanExporter）
provider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
trace.set_tracer_provider(provider)

# 2. 服务端提取 traceparent 并创建 SpanKind.SERVER
srv = http.Server(
    address="0.0.0.0:8000",
    middlewares=[otel_tracing.server()],
)

# 3. 客户端自动创建子 Span (SpanKind.CLIENT) 并注入 traceparent 到下游 Header
cli = http.Client(
    "http://127.0.0.1:8000",
    middlewares=[otel_tracing.client()],
)
```
