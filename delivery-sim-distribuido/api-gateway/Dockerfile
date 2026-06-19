FROM python:3.11-slim

WORKDIR /app

COPY api-gateway/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto /app/proto
RUN python -m grpc_tools.protoc \
    -I/app/proto \
    --python_out=/app \
    --grpc_python_out=/app \
    /app/proto/worker.proto \
    /app/proto/aggregator.proto

COPY api-gateway/main.py .

ENV WORKER_HOSTS=worker-simulation-1:50051,worker-simulation-2:50051
ENV AGGREGATOR_HOST=aggregator-stats:50052
ENV WORKER_TIMEOUT_S=10
ENV AGGREGATOR_TIMEOUT_S=5

EXPOSE 8000

CMD ["python", "main.py"]
