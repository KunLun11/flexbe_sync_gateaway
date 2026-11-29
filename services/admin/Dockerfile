FROM python:3.13-slim

RUN pip install --no-cache-dir uv==0.11.31

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app/services/admin"

WORKDIR /app

COPY pyproject.toml uv.lock .python-version ./
COPY shared ./shared
COPY services ./services

RUN uv sync --frozen --no-dev --package admin

# Collect admin/Unfold static files into STATIC_ROOT; WhiteNoise serves them.
ENV DJANGO_SETTINGS_MODULE=config.settings \
    PYTHONPATH=/app/services/admin
RUN cd /app/services/admin && python manage.py collectstatic --noinput

RUN useradd --create-home --uid 10001 appuser \
    && mkdir -p /data/uploads \
    && chown -R appuser:appuser /data /app/services/admin

USER appuser

WORKDIR /app/services/admin

EXPOSE 8000

CMD ["sh", "-c", "python manage.py migrate --noinput && python manage.py setup_admin && exec uvicorn config.asgi:application --host 0.0.0.0 --port 8000 --workers 1 --loop uvloop"]
