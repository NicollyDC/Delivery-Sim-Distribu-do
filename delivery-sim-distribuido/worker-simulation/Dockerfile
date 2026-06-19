FROM python:3.11-slim

WORKDIR /app

COPY worker-simulation/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto /app/proto
RUN python -m grpc_tools.protoc \
    -I/app/proto \
    --python_out=/app \
    --grpc_python_out=/app \
    /app/proto/worker.proto

COPY worker-simulation/server.py .

ENV GRPC_PORT=50051
ENV WORKER_ID=worker-simulation

CMD ["python", "server.py"]
