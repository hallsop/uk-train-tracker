FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:${PATH}" \
    PYTHONPATH="/app"

# confluent-kafka ships manylinux wheels, but build tools/certs are kept in
# case a source build is ever triggered on this base image/arch.
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

WORKDIR /app

# Install dependencies first so they're cached independently of source changes.
COPY pyproject.toml ./
RUN uv sync --group examples --no-install-project

COPY . .
RUN uv sync --group examples

ENTRYPOINT ["python"]
# No sensible default - docker-compose.yml (and any other run config) always
# overrides this with the actual example script to run.
CMD ["examples/pub_crawl_bot.py"]
