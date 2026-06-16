FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml .
RUN pip install --no-cache-dir -e ".[dev]"

COPY src/ src/
COPY pipeline.yaml .

ENTRYPOINT ["python", "-m", "src.flow"]
