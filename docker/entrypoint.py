"""Docker 多服务启动守护：同时启动 JupyterLab(16666)、FastAPI(16667)、RPC(16668)。"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _build_services() -> list[tuple[str, list[str], dict[str, str]]]:
    jupyter_port = os.getenv("JUPYTER_PORT", "16666")
    fastapi_port = os.getenv("FASTAPI_PORT", "16667")
    rpc_port = os.getenv("RPC_PORT", "16668")

    cache_root = Path(os.getenv("TDX_DOCKER_CACHE_ROOT", "/var/cache/pytdxdata"))
    for sub in ("fastapi", "rpc", "jupyter", "runtime"):
        (cache_root / sub).mkdir(parents=True, exist_ok=True)

    fastapi_cmd = [
        sys.executable,
        "-m",
        "uvicorn",
        "examples.fastapi_server:app",
        "--host",
        "0.0.0.0",
        "--port",
        fastapi_port,
    ]
    if _env_bool("UVICORN_RELOAD", True):
        fastapi_cmd.extend(
            ["--reload", "--reload-dir", "/app/examples", "--reload-dir", "/app/src"]
        )

    jupyter_cmd = [
        sys.executable,
        "-m",
        "jupyter",
        "lab",
        "--ip=0.0.0.0",
        f"--port={jupyter_port}",
        "--no-browser",
        "--allow-root",
        "--IdentityProvider.token=",
        "--ServerApp.password=",
        "--ServerApp.password_required=False",
        "--ServerApp.allow_origin=*",
        "--ServerApp.allow_remote_access=True",
        "--ServerApp.root_dir=/app",
    ]

    rpc_cmd = [
        sys.executable,
        "-u",
        "examples/rpc_server.py",
        "--host",
        "0.0.0.0",
        "--port",
        rpc_port,
        "--cache-dir",
        os.getenv("RPC_CACHE_DIR", str(cache_root / "rpc")),
    ]

    base_env = os.environ.copy()
    base_env.setdefault("PYTHONUNBUFFERED", "1")

    jupyter_env = base_env.copy()
    jupyter_env.setdefault("JUPYTER_RUNTIME_DIR", str(cache_root / "runtime"))
    jupyter_env.setdefault("TDX_CACHE_DIR", str(cache_root / "jupyter"))

    fastapi_env = base_env.copy()
    fastapi_env["TDX_CACHE_DIR"] = os.getenv("TDX_CACHE_DIR", str(cache_root / "fastapi"))

    rpc_env = base_env.copy()

    return [
        ("jupyterlab", jupyter_cmd, jupyter_env),
        ("fastapi", fastapi_cmd, fastapi_env),
        ("rpc", rpc_cmd, rpc_env),
    ]


def main() -> int:
    services = _build_services()
    procs: list[tuple[str, subprocess.Popen[bytes]]] = []
    stopping = False

    def _shutdown(signum: int, _frame: object = None) -> None:
        nonlocal stopping
        if stopping:
            return
        stopping = True
        print(f"[entrypoint] 收到信号 {signum}，正在关闭所有服务...", flush=True)
        for name, proc in procs:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                print(f"[entrypoint] 已发送 SIGTERM -> {name} (pid={proc.pid})", flush=True)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    for name, cmd, env in services:
        print(f"[entrypoint] 启动 {name}: {' '.join(cmd)}", flush=True)
        proc = subprocess.Popen(
            cmd,
            cwd="/app",
            env=env,
            start_new_session=True,
        )
        procs.append((name, proc))

    exit_code = 0
    try:
        while not stopping:
            for name, proc in procs:
                rc = proc.poll()
                if rc is not None:
                    print(f"[entrypoint] 服务 {name} 退出 (code={rc})，终止其余服务...", flush=True)
                    exit_code = rc if rc != 0 else 1
                    _shutdown(signal.SIGTERM)
                    break
            time.sleep(0.5)
    finally:
        deadline = time.monotonic() + 10.0
        for name, proc in procs:
            while proc.poll() is None and time.monotonic() < deadline:
                time.sleep(0.2)
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                print(f"[entrypoint] 强制结束 {name} (pid={proc.pid})", flush=True)

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
