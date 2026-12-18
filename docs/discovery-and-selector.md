# 服务发现与负载均衡

`kratos-py` 的核心库不绑定任何第三方注册中心 SDK，而是提供与 `go-kratos` 完全一致的 **`Discovery` / `Watcher` / `Registrar`** 协议抽象，以及完整的客户端负载均衡器（`WRR`、`P2C + EWMA`、`Random`、FNV-1a `Subset`、`NodeFilter`）。

---

## 一、核心协议定义 (`kratos.registry`)

```python
from kratos.registry import Discovery, Registrar, ServiceInstance, Watcher
```

- **`ServiceInstance`**：
  ```python
  ServiceInstance(
      id="pod-1",
      name="order-service",
      version="v2.1.0",
      metadata={"weight": "10", "env": "canary"},
      endpoints=[
          "http://10.0.1.12:8000",
          "grpc://10.0.1.12:9000",
      ],
  )
  ```
- **`Discovery`**：实现 `async def get_service(service_name: str) -> list[ServiceInstance]` 与 `async def watch(service_name: str) -> Watcher`。
- **`Watcher`**：实现 `async def next() -> list[ServiceInstance]`（首次有实例立即返回，后续仅在实例变化时返回）与 `async def stop() -> None`。
- **`Registrar`**：实现 `async def register(service: ServiceInstance)` 与 `async def deregister(service: ServiceInstance)`，可传入 `kratos.App(registrar=...)`。

---

## 二、快速接入自定义注册中心

下面演示如何用 ~40 行代码封装一个基于轮询（或 Watch 推送）的自定义 `Discovery`（例如对接你的 Nacos / Consul / Etcd / 内部配置平台）：

```python
import asyncio
from kratos.registry import ServiceInstance


class PollingWatcher:
    def __init__(self, fetch_fn, service_name: str, interval: float = 5.0) -> None:
        self._fetch_fn = fetch_fn
        self._service_name = service_name
        self._interval = interval
        self._stopped = False
        self._first = True
        self._last: list[ServiceInstance] = []

    async def next(self) -> list[ServiceInstance]:
        while not self._stopped:
            instances = await self._fetch_fn(self._service_name)
            if self._first and instances:
                self._first = False
                self._last = instances
                return instances
            if instances and instances != self._last:
                self._last = instances
                return instances
            await asyncio.sleep(self._interval)
        raise asyncio.CancelledError("watcher stopped")

    async def stop(self) -> None:
        self._stopped = True


class MyRegistryDiscovery:
    async def get_service(self, service_name: str) -> list[ServiceInstance]:
        # 在此调用你的注册中心 HTTP/SDK 接口并转换为 ServiceInstance 列表
        return [
            ServiceInstance(
                id="inst-1",
                name=service_name,
                version="v1",
                endpoints=["http://10.0.0.1:8000", "grpc://10.0.0.1:9000"],
            )
        ]

    async def watch(self, service_name: str) -> PollingWatcher:
        return PollingWatcher(self.get_service, service_name)
```

对于本地开发、静态地址列表或单元测试，可直接使用内置的 `registry.MemoryDiscovery`（同时实现了 `Discovery` 与 `Registrar`，并支持通过 `set_service()` 实时推送变更）：

```python
from kratos import registry

disc = registry.MemoryDiscovery(
    {
        "helloworld": [
            registry.ServiceInstance(
                id="1",
                name="helloworld",
                version="v1",
                metadata={"weight": "5"},
                endpoints=["http://127.0.0.1:8001", "grpc://127.0.0.1:9001"],
            ),
            registry.ServiceInstance(
                id="2",
                name="helloworld",
                version="v2",
                metadata={"weight": "1"},
                endpoints=["http://127.0.0.1:8002", "grpc://127.0.0.1:9002"],
            ),
        ]
    }
)
```

!!! tip "防抖保护机制"
    与 `go-kratos` 一致，`Resolver` 在收到空节点列表时**拒绝覆盖**现有可用节点表并打印告警，防止注册中心瞬时抖动把流量全部摘空。

---

## 三、负载均衡器与子集路由 (`kratos.selector`)

### 1. 内置负载均衡算法

| 算法 | 构造方式 | 适用场景 |
| :--- | :--- | :--- |
| **WRR**（默认全局） | `selector.wrr.new_builder()` | Nginx 平滑加权轮询，自动读取 `instance.metadata["weight"]`（默认 `100`） |
| **P2C + EWMA** | `selector.p2c.new_builder()` | 二选一 + EWMA 实时延迟/并发/错误率自适应惩罚，推荐生产高并发使用 |
| **Random** | `selector.random.new_builder()` | 均匀随机选取 |

你可以设置全局默认策略，也可以在单个 Client 上单独覆盖：

```python
from kratos import selector
from kratos.selector import p2c
from kratos.transport import grpc as kgrpc, http

# 方式 1：修改全局默认均衡器为 P2C + EWMA
selector.set_global_selector(p2c.new_builder())

# 方式 2：在单个客户端上独立指定
cli = await http.new_client(
    "discovery:///helloworld",
    discovery=disc,
    block=True,
    subset_size=25,                    # FNV-1a 32-bit 一致性哈希子集上限（0 表示关闭）
    selector_builder=p2c.new_builder(),
)
```

### 2. 灰度与标签路由 (`NodeFilter`)

`NodeFilter` 支持客户端级默认过滤和单次调用级动态过滤：

```python
from kratos.selector import filter as node_filter
from kratos.transport import http

# 客户端级：只访问 env=canary 的节点
cli = await http.new_client(
    "discovery:///helloworld",
    discovery=disc,
    block=True,
    node_filters=[node_filter.metadata("env", "canary")],
)

# 单次调用级：动态路由到 v2 版本
rep = await greeter.say_hello(
    req,
    http.WithCallNodeFilters(node_filter.version("v2")),
)
```

也可以在自定义中间件中通过 `selector.from_peer_context()` 获取本次 RPC 实际命中的节点信息：

```python
from kratos import middleware, selector

def log_peer_mw(handler: middleware.Handler) -> middleware.Handler:
    async def _inner(req):
        reply = await handler(req)
        peer = selector.from_peer_context()
        if peer is not None and peer.node is not None:
            print("本次命中节点:", peer.node.address, peer.node.version)
        return reply
    return _inner
```
