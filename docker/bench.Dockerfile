ARG PYTHON_IMAGE=python:3.15.2-slim-trixie
FROM ${PYTHON_IMAGE}
ARG UV_VERSION=0.13.9

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    PATH="/opt/venv/bin:${PATH}" \
    PYTHONPATH=/app:/app/src

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir uv==${UV_VERSION}

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --group dev

RUN printf '#!/bin/sh\nexec python -m rmqbench "$@"\n' > /usr/local/bin/rmqbench \
 && chmod +x /usr/local/bin/rmqbench

CMD ["sleep", "infinity"]
