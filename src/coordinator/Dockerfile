FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    default-libmysqlclient-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/common/ /app/src/common/
COPY src/coordinator/ /app/src/coordinator/
COPY src/__init__.py /app/src/__init__.py

ENV PYTHONPATH=/app

EXPOSE 8000

CMD ["uvicorn", "src.coordinator.main:app", "--host", "0.0.0.0", "--port", "8000"]
