FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    CURLING_HOST=0.0.0.0 \
    CURLING_PORT=8000 \
    CURLING_DB_PATH=/tmp/curling_sheet_rank/rink_state.sqlite \
    CURLING_EXPORT_DIR=/tmp/curling_sheet_rank/exports

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests
COPY docs ./docs
COPY README.md ./

RUN mkdir -p /tmp/curling_sheet_rank/exports

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).read()"

CMD ["python3", "-m", "curling_sheet_rank.server"]
