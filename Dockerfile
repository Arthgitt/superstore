FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app

# Install dependencies first so code changes do not invalidate this layer.
COPY pyproject.toml README.md ./
RUN mkdir -p src/superstore && touch src/superstore/__init__.py && pip install . && pip uninstall -y superstore-lite

COPY src ./src
RUN pip install --no-deps .

WORKDIR /var/lib/superstore
ENTRYPOINT ["superstore"]
