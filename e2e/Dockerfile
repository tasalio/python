FROM python:3.12-slim
WORKDIR /sdk
COPY pyproject.toml README.md LICENSE CHANGELOG.md ./
COPY tasalio tasalio
RUN pip install --no-cache-dir ".[django,fastapi,flask,celery]" fastapi uvicorn gunicorn gevent packaging redis requests httpx
COPY e2e/apps /apps
