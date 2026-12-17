"""Pytest session fixtures compiling test protos with protoc-gen-py-http and protoc-gen-py-errors."""

from __future__ import annotations

import importlib
import os
import pathlib
import subprocess
import sys
from typing import Any

import google.api
import pytest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
PROTOS_DIR = ROOT_DIR / "tests" / "protos"
KRATOS_SRC_DIR = ROOT_DIR / "src" / "kratos"


def compile_test_protos(
    out_dir: pathlib.Path,
    *,
    http_opt: str = "",
) -> None:
    """Invoke grpc_tools.protoc with real protoc-gen-py-http and protoc-gen-py-errors scripts."""
    out_dir.mkdir(parents=True, exist_ok=True)
    # Locate googleapis-common-protos site-packages root (parent of google/api)
    google_api_dir = pathlib.Path(next(iter(google.api.__path__)))
    site_packages_dir = google_api_dir.parent.parent

    venv_bin = pathlib.Path(sys.executable).parent
    http_plugin = venv_bin / "protoc-gen-py-http"
    errors_plugin = venv_bin / "protoc-gen-py-errors"

    cmd = [
        sys.executable,
        "-m",
        "grpc_tools.protoc",
        f"-I{PROTOS_DIR}",
        f"-I{KRATOS_SRC_DIR}",
        f"-I{site_packages_dir}",
        f"--plugin=protoc-gen-py-http={http_plugin}",
        f"--plugin=protoc-gen-py-errors={errors_plugin}",
        f"--python_out={out_dir}",
        f"--pyi_out={out_dir}",
        f"--grpc_python_out={out_dir}",
        f"--py-http_out={out_dir}",
        f"--py-errors_out={out_dir}",
    ]
    if http_opt:
        cmd.append(f"--py-http_opt={http_opt}")

    cmd.extend(
        [
            "errors/errors.proto",
            "testservice/v1/error_reason.proto",
            "testservice/v1/testservice.proto",
        ]
    )

    env = dict(os.environ)
    env["PATH"] = f"{venv_bin}{os.pathsep}{env.get('PATH', '')}"
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env)
    if proc.returncode != 0:
        raise RuntimeError(
            f"protoc failed (rc={proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )

    # Ensure packages are importable
    (out_dir / "errors" / "__init__.py").touch()
    (out_dir / "testservice" / "__init__.py").touch()
    (out_dir / "testservice" / "v1" / "__init__.py").touch()


@pytest.fixture(scope="session")
def generated_protos(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    out_dir = tmp_path_factory.mktemp("gen_protos")
    compile_test_protos(out_dir)

    sys.path.insert(0, str(out_dir))
    importlib.invalidate_caches()

    pb2 = importlib.import_module("testservice.v1.testservice_pb2")
    pb2_grpc = importlib.import_module("testservice.v1.testservice_pb2_grpc")
    pb2_http = importlib.import_module("testservice.v1.testservice_pb2_http")
    err_pb2 = importlib.import_module("testservice.v1.error_reason_pb2")
    err_helpers = importlib.import_module("testservice.v1.error_reason_pb2_errors")

    return {
        "out_dir": out_dir,
        "pb2": pb2,
        "pb2_grpc": pb2_grpc,
        "pb2_http": pb2_http,
        "err_pb2": err_pb2,
        "err_helpers": err_helpers,
    }
