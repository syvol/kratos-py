"""kratos-py: Python async microservice client & toolkit compatible with go-kratos v3."""

from kratos import encoding, errors, metadata, middleware, registry, selector, transport

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "errors",
    "metadata",
    "encoding",
    "registry",
    "selector",
    "transport",
    "middleware",
]
