FROM python:3.13-slim

RUN pip install --no-cache-dir uv==0.11.31

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app/services/orchestrator/src"

WORKDIR /app

COPY pyproject.toml uv.lock .python-version ./
COPY shared ./shared
COPY services ./services

RUN uv sync --frozen --no-dev --package orchestrator

RUN useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app/services/orchestrator

USER appuser

WORKDIR /app/services/orchestrator

CMD ["sh", "-c", "alembic upgrade head && python -m orchestrator"]
