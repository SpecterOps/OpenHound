# syntax=docker/dockerfile:1

# Updated version of the OpenHound container build to re-use the same base images and install
# a custom version of Python instead of relying on the distroless version

# Base image used to copy UV
FROM ghcr.io/astral-sh/uv:0.13.15 AS uv

# This is the base image for both the build stage and runtime
FROM gcr.io/distroless/cc-debian13:nonroot AS runtime-base

## The :nonroot tag already defaults to this user, just making sure this is explicit
USER 65532:65532

# Build stage
## Install the pinned Python version and build the virtualenv
FROM runtime-base AS builder

## Copy UV from our uv stage
COPY --from=uv /uv /usr/local/bin/uv

ARG PYTHON_VERSION=3.13.14

## Set the required UV environment variables to:
## UV_PYTHON: Setting the Python version to use
## UV_PYTHON_INSTALL_DIR: Where to install (managed) Python versions
## UV_PYTHON_PREFERENCE: Which Python install to use, in our case only use the UV-managed version
## UV_COMPILE_BYTECODE: Compile every package to .pyc during sync
## UV_LINK_MODE: Copy files from our uv cache to the virtual environment instead of linking them
## UV_NO_DEV: Skip installing dev dependencies
ENV UV_PYTHON=${PYTHON_VERSION} \
    UV_PYTHON_INSTALL_DIR=/home/nonroot/python \
    UV_PYTHON_PREFERENCE=only-managed \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_DEV=1

## Install the specified Python version
RUN --mount=type=cache,target=/home/nonroot/.cache/uv,uid=65532,gid=65532 \
    ["uv", "python", "install", "--no-bin"]

## From here on uv must use the interpreter above and never download another version
ENV UV_PYTHON_DOWNLOADS=never

ARG OPENHOUND_VERSION
ENV SETUPTOOLS_SCM_PRETEND_VERSION=${OPENHOUND_VERSION}

## Copy only the source and metadata needed to build and run the project
COPY --chown=nonroot:nonroot pyproject.toml uv.lock README.md LICENSE.md /app/
COPY --chown=nonroot:nonroot src/ /app/src/
WORKDIR /app

## Install the project dependencies
RUN --mount=type=cache,target=/home/nonroot/.cache/uv,uid=65532,gid=65532 \
    ["uv", "sync", "--frozen", "--extra", "all"]

## Since we now use a distroless version of our image, we can't use a regular shell anymore to create the directory so lets use Python instead
RUN ["/app/.venv/bin/python", "-c", "from pathlib import Path; Path('/home/nonroot/state/openhound/runs').mkdir(parents=True, mode=0o700, exist_ok=True)"]


# Runtime stage
FROM runtime-base AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    VIRTUAL_ENV=/app/.venv \
    PATH="/app/.venv/bin:${PATH}" \
    OPENHOUND_DEFAULT_RUNS_DIRECTORY=/var/lib/openhound/runs

# The interpreter and the app are owned by root:root (0755/0644), so the
# nonroot process can read and run them but cannot modify them
COPY --from=builder --chown=0:0 /home/nonroot/python /home/nonroot/python
COPY --from=builder --chown=0:0 /app /app

# Only the runs directory is writable by the runtime user.
COPY --from=builder --chown=65532:65532 /home/nonroot/state/openhound /var/lib/openhound

WORKDIR /app

# CLI image
FROM base AS cli
ENTRYPOINT ["/app/.venv/bin/python", "-m", "openhound"]
CMD ["--help"]


# Scheduler image
FROM base AS enterprise
ENTRYPOINT ["/app/.venv/bin/python", "/app/src/scheduler.py"]
