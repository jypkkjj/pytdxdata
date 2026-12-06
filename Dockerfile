FROM rust:1-slim AS rust-toolchain
FROM ghcr.io/astral-sh/uv:latest AS uv-bin

# ------------------------------------------------------------------
# Stage 1: 构建 Linux Rust PyO3 扩展 (_core.abi3.so) 并安装 Python 依赖
# ------------------------------------------------------------------
FROM python:3.13-slim AS builder

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH="/usr/local/cargo/bin:${PATH}" \
    UV_LINK_MODE=copy

COPY --from=rust-toolchain /usr/local/cargo /usr/local/cargo
COPY --from=rust-toolchain /usr/local/rustup /usr/local/rustup
COPY --from=uv-bin /uv /usr/local/bin/uv

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libc6-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY rust ./rust

RUN uv venv /opt/build-venv \
    && uv pip install --python /opt/build-venv/bin/python maturin \
    && uv venv --seed /opt/venv \
    && /opt/build-venv/bin/maturin build --release -m rust/tdx-core/Cargo.toml -i /opt/venv/bin/python --out /wheels \
    && uv pip install --python /opt/venv/bin/python --no-deps /wheels/pytdxdata-*.whl \
    && uv pip install --python /opt/venv/bin/python \
        "dolphindb>=3.0.6.2" \
        "jupyterlab>=4.6.7" \
        "nest-asyncio>=1.6.0" \
        "pandas>=2.0" \
        "uvloop>=0.21" \
        "fastapi>=0.141.1" \
        "uvicorn[standard]>=0.53.0" \
    && mkdir -p /opt/native \
    && mv /opt/venv/lib/python3.13/site-packages/pytdxdata/_core.abi3.so /opt/native/_core.abi3.so \
    && find /opt/venv -type d -name "__pycache__" -exec rm -rf {} + \
    && find /opt/venv -type f \( -name "*.pyc" -o -name "*.pyo" \) -delete

# ------------------------------------------------------------------
# Stage 2: 精简运行镜像（源码运行时通过 docker-compose 挂载至 /app）
# ------------------------------------------------------------------
FROM python:3.13-slim AS runtime

COPY --from=builder /opt/venv /opt/venv
COPY --from=builder /opt/native /opt/native

ENV VIRTUAL_ENV="/opt/venv" \
    PATH="/opt/venv/bin:${PATH}" \
    PYTHONPATH="/app/src:/app" \
    PYTDXDATA_NATIVE_SO="/opt/native/_core.abi3.so" \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai

# JupyterLab Terminal 以 login shell (bash -l) 启动，/etc/profile 会重置 PATH，
# 因此通过 /etc/profile.d/venv.sh 将 /opt/venv/bin 重新置顶。
RUN printf 'export VIRTUAL_ENV="/opt/venv"\ncase ":${PATH}:" in\n  *:/opt/venv/bin:*) ;;\n  *) export PATH="/opt/venv/bin:${PATH}" ;;\nesac\n' > /etc/profile.d/venv.sh

WORKDIR /app

COPY docker /opt/docker

EXPOSE 16666 16667 16668

ENTRYPOINT ["python", "/opt/docker/entrypoint.py"]
