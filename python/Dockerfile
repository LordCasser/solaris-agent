FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SOLARIS_DATA_DIR=/app/data

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
COPY examples ./examples
RUN python -m pip install --no-cache-dir . \
    && mkdir -p /app/data \
    && useradd --create-home --uid 10001 app \
    && chown -R app:app /app

USER app
EXPOSE 3000
CMD ["python", "examples/server.py"]
