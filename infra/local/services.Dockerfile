FROM python:3.12-slim AS producer
RUN pip install --no-cache-dir confluent-kafka requests

FROM python:3.12-slim AS api
RUN pip install --no-cache-dir fastapi "uvicorn[standard]" cassandra-driver
