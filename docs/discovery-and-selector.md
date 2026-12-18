# 服务发现与负载均衡

`kratos-py` 的核心库不绑定第三方商业注册中心 SDK，提供与 `go-kratos` 完全一致的 **`Discovery` / `Watcher` / `Registrar`** 协议抽象、内置零额外依赖的 **Kubernetes 原生服务发现（`kratos.contrib.registry.kubernetes.KubeDiscovery`，对标 Go `sercand/kuberesolver`）**，以及完整的客户端负载均衡器（`WRR`、`P2C + EWMA`、`Random`、FNV-1a `Subset`、`NodeFilter`）。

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

## 二、内置 Kubernetes 服务发现（`KubeDiscovery`）

在 Kubernetes 集群中，gRPC 基于 HTTP/2 长连接复用，直连 `ClusterIP` Service 时会被 `kube-proxy` 固定在单个后端 Pod 上导致负载倾斜。`kratos-py` 内置了零额外依赖的 `kratos.contrib.registry.kubernetes.KubeDiscovery`（别名 `KubeResolverDiscovery`，设计思路与 Go 生态的 [`sercand/kuberesolver`](https://github.com/sercand/kuberesolver) 一致）：

- **零额外依赖**：直接复用核心库已有的 `httpx.AsyncClient` 与标准库 `ssl`，直连 Kubernetes API Server 执行 `LIST` + 流式 NDJSON `Watch`（含 `allowWatchBookmarks=true`）。
- **双资源支持**：同时支持 `v1/Endpoints`（默认）与 `discovery.k8s.io/v1/EndpointSlices`（推荐大规模集群或需要可用区亲和路由时开启）。
- **自动凭据与容错**：在 Pod 内自动读取 `KUBERNETES_SERVICE_HOST` / `KUBERNETES_SERVICE_PORT`、集群 CA 证书、当前 Namespace 与 Projected ServiceAccount Token（每次 `LIST` / `Watch` 动态重载 Token 文件，自动适配 Token 轮换）；遇到 `410 Gone` / `Expired` 时自动无感 re-LIST。
- **HTTP 与 gRPC 通用**：同一份 `KubeDiscovery` 实例可同时驱动 `grpc.ClientChannel`（通过 `SubChannelPool` 直连每个 Pod IP 实现 L7 负载均衡）与 `http.Client`。

### 1. 快速接入（集群内 Pod 与本地调试）

=== "集群内 Pod（推荐 `endpointslices`）"

    ```python
    from kratos.contrib.registry.kubernetes import KubeDiscovery
    from kratos.selector import p2c
    from kratos.transport import grpc as kgrpc, http

    # 方式 1（集群内最简）：省略 discovery 参数时，kubernetes:// 会自动创建集群内 KubeDiscovery
    # async with kgrpc.ClientChannel("kubernetes://order-service.prod:grpc", block=True) as ch:
    #     ...

    # 方式 2（推荐生产）：显式配置 resource="endpointslices" 并由 HTTP 与 gRPC 客户端共享
    async with KubeDiscovery(resource="endpointslices") as kube_disc:
        # 1. gRPC 客户端：使用 SubChannelPool 直连每个 Pod + P2C(EWMA) 负载均衡
        async with kgrpc.ClientChannel(
            "kubernetes://order-service.prod:grpc",
            discovery=kube_disc,
            selector_builder=p2c.new_builder(),
            block=True,
        ) as ch:
            stub = order_pb2_grpc.OrderServiceStub(ch)
            reply = await stub.GetOrder(order_pb2.GetOrderRequest(id="1001"))

        # 2. HTTP 客户端：复用同一份 KubeDiscovery
        async with http.Client(
            "kubernetes://order-service.prod:http",
            discovery=kube_disc,
            block=True,
        ) as cli:
            order_http = order_pb2_http.OrderServiceHTTPClient(cli)
            reply = await order_http.get_order(order_pb2.GetOrderRequest(id="1001"))
    ```

=== "本地通过 `kubectl proxy` 调试"

    ```bash
    # 本地先启动 kube-apiserver 代理
    kubectl proxy --port=8001
    ```

    ```python
    from kratos.contrib.registry.kubernetes import KubeDiscovery

    kube_disc = KubeDiscovery(
        api_server="http://127.0.0.1:8001",
        namespace="prod",
        resource="endpoints",
    )
    instances = await kube_disc.get_service("order-service:grpc")
    ```

### 2. 支持的 `kubernetes://` URI 格式与端口推导

`KubeDiscovery` 使用双斜杠 `kubernetes://` 目标格式，解析规则如下：

| `kubernetes://` 目标 | 解析出的 Service | 解析出的 Namespace | 端口过滤 (`port_hint`) |
| :--- | :--- | :--- | :--- |
| `kubernetes://order-service` | `order-service` | 当前 Pod Namespace（默认 `default`） | 无（按协议自动匹配） |
| `kubernetes://order-service:9000` | `order-service` | 当前 Pod Namespace | 仅端口号 `9000` |
| `kubernetes://order-service:grpc` | `order-service` | 当前 Pod Namespace | 仅端口名 `grpc` |
| `kubernetes://order-service.prod:9000` | `order-service` | `prod` | 仅端口号 `9000` |
| `kubernetes://order-service.prod.svc.cluster.local:grpc` | `order-service` | `prod` | 仅端口名 `grpc` |
| `kubernetes://prod/order-service:9000` | `order-service` | `prod` | 仅端口号 `9000` |

**协议推导规则**：

- 若 Kubernetes Port 声明了 `appProtocol` 或 `name`（如 `grpc`、`grpcs`、`kubernetes.io/h2c`、`http2`、`http`、`https`），自动生成对应 scheme（如 `grpc://10.244.0.11:9000`、IPv6 自动加方括号 `grpc://[fd00::1]:9000`）。
- 若端口未命名且无 `appProtocol`，默认同时发射 `default_schemes=("grpc", "http")`，因此同一个 Service 可同时被 gRPC 与 HTTP 客户端发现。
- 未就绪 Pod（`Endpoints.notReadyAddresses` 或 `EndpointSlice` 中 `conditions.ready == False` / `conditions.terminating == True`）会被自动剔除。

### 3. `Endpoints` vs `EndpointSlices` 与同可用区（Zone）拓扑路由

| 对比维度 | `resource="endpoints"`（默认） | `resource="endpointslices"`（推荐生产） |
| :--- | :--- | :--- |
| Kubernetes API | `v1/Endpoints` | `discovery.k8s.io/v1/EndpointSlices` |
| 大规模服务（>100 Pod） | 单次变更全量推送整个 Endpoints 对象 | 按片（默认每片最多 100 节点）增量更新，自动聚合与去重 |
| 拓扑元数据 (`metadata`) | `namespace`、`node`、`pod` | 额外提供 **`zone`**（可用区）以及精确的 `ready` / `terminating` 状态 |
| 双栈（IPv4/IPv6） | 仅主地址族 | 原生支持双栈 Slice 聚合 |

开启 `resource="endpointslices"` 后，可直接结合 `kratos.selector.filter.metadata("zone", ...)` 实现同可用区优先/隔离路由：

```python
import os
from kratos.contrib.registry.kubernetes import KubeDiscovery
from kratos.selector import filter as node_filter, p2c
from kratos.transport import grpc as kgrpc

kube_disc = KubeDiscovery(resource="endpointslices")

# 仅将流量路由到同可用区 Pod（通过 Downward API 或节点标签注入 POD_ZONE）
channel = kgrpc.ClientChannel(
    "kubernetes://payment.prod:grpc",
    discovery=kube_disc,
    selector_builder=p2c.new_builder(),
    node_filters=[node_filter.metadata("zone", os.environ["POD_ZONE"])],
    block=True,
)
```

### 4. 与 Headless Service DNS 方案对比

如果只需要最基础的 gRPC 轮询且不想配置任何 RBAC，Python `grpcio` 也可配合 Kubernetes Headless Service（`clusterIP: None`）使用 `dns:///order-service.prod.svc.cluster.local:9000` 与 `grpc.lb_policy_name=round_robin`。两者对比如下：

| 维度 | `KubeDiscovery`（Watch API） | Headless Service + gRPC `dns:///` |
| :--- | :--- | :--- |
| Service 改造 | **无需改造**，直接复用现有 `ClusterIP` Service | 必须额外创建 `clusterIP: None` 的 Headless Service |
| 扩缩容感知延迟 | **毫秒级实时推送**（API Server Watch） | 受 CoreDNS TTL 缓存与 gRPC 重解析周期影响 |
| 负载均衡与治理 | 完整支持 `WRR`、`P2C(EWMA)`、`Subset(25)`、`zone` 过滤、熔断 | 仅基础 `round_robin`，无延迟自适应与拓扑过滤 |
| 协议覆盖 | **HTTP + gRPC 统一支持** | 仅 gRPC |
| RBAC 权限 | 需授予最小只读 `get`/`list`/`watch` 权限 | 无需 RBAC |

### 5. 最小 RBAC 权限清单

为调用方 Pod 使用的 `ServiceAccount` 授予最小只读权限即可（跨命名空间访问时可将 `Role` / `RoleBinding` 替换为 `ClusterRole` / `ClusterRoleBinding`）：

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: kratos-kube-discovery-reader
  namespace: prod
rules:
  # 使用 resource="endpoints" 时需要
  - apiGroups: [""]
    resources: ["endpoints"]
    verbs: ["get", "list", "watch"]
  # 使用 resource="endpointslices" 时需要
  - apiGroups: ["discovery.k8s.io"]
    resources: ["endpointslices"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: kratos-kube-discovery-reader-binding
  namespace: prod
subjects:
  - kind: ServiceAccount
    name: my-python-client-sa
    namespace: prod
roleRef:
  kind: Role
  name: kratos-kube-discovery-reader
  apiGroup: rbac.authorization.k8s.io
```

---

## 三、快速接入自定义注册中心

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

## 四、负载均衡器与子集路由 (`kratos.selector`)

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
