FROM python:3.11-slim

WORKDIR /app

COPY aggregator-stats/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto /app/proto
RUN python -m grpc_tools.protoc \
    -I/app/proto \
    --python_out=/app \
    --grpc_python_out=/app \
    /app/proto/worker.proto \
    /app/proto/aggregator.proto

COPY aggregator-stats/server.py .

CMD ["python", "server.py"]
