FROM python:3.11.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY ingest/ ingest/
# config.yaml is mounted at runtime (see docker-compose.yml); data/ is a bind mount.
