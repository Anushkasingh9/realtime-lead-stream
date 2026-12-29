FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY dashboard/ ./dashboard/
COPY pyproject.toml .

# Default: publish 600 events, consume into DuckDB, inspect DLQ, and run benchmark
CMD ["sh", "-c", "python -m src.producer --count 600 && python -m src.consumer && python -m src.replay_dlq --action inspect && python -m src.benchmark"]
