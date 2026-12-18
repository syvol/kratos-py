"""Built-in contrib registry implementations for kratos-py."""

from kratos.contrib.registry import kubernetes
from kratos.contrib.registry.kubernetes import (
    KubeDiscovery,
    KubeResolverDiscovery,
    KubeTarget,
    endpoints_to_instances,
    endpointslices_to_instances,
    parse_kube_target,
)

__all__ = [
    "kubernetes",
    "KubeDiscovery",
    "KubeResolverDiscovery",
    "KubeTarget",
    "parse_kube_target",
    "endpoints_to_instances",
    "endpointslices_to_instances",
]
