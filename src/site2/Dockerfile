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
COPY src/site2/ /app/src/site2/
COPY src/__init__.py /app/src/__init__.py

ENV PYTHONPATH=/app

EXPOSE 8002

CMD ["uvicorn", "src.site2.main:app", "--host", "0.0.0.0", "--port", "8002"]
