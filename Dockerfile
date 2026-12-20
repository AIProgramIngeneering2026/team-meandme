FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.12.15 /uv /bin/uv
WORKDIR /app
ENV PATH="/app/.venv/bin:${PATH}" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never MEANDME_DB=/tmp/meandme.sqlite3
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev --no-editable
COPY alembic.ini logging.json ./
COPY migrations ./migrations
COPY tools/import_sqlite_jobs.py ./tools/import_sqlite_jobs.py
USER 10001:10001
EXPOSE 8000
CMD ["sh", "-c", "alembic upgrade head && exec uvicorn meandme.api:create_app --factory --host 0.0.0.0 --port 8000 --workers 1 --no-access-log --log-config logging.json"]
