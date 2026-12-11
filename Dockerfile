FROM ghcr.io/astral-sh/uv:0.13.13 AS uv
FROM python:3.12-slim-bookworm
COPY --from=uv /uv /usr/local/bin/uv
COPY --from=denoland/deno:bin-2.9.9 /deno /usr/local/bin/deno
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --create-home mysaver \
 && install -d -o 10001 -g 10001 /data
ENV PATH=/app/.venv/bin:$PATH MYSAVER_DATA=/data PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --no-dev --locked --no-install-project && uv cache clean
COPY mysaver ./mysaver
USER 10001
CMD ["python", "-m", "mysaver"]
