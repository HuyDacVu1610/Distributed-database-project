FROM python:3.12-slim

WORKDIR /app

# Install system dependencies for MySQL client
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    default-libmysqlclient-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY src/common/ /app/src/common/
COPY src/site1/ /app/src/site1/
COPY src/__init__.py /app/src/__init__.py

# Set Python path
ENV PYTHONPATH=/app

EXPOSE 8001

CMD ["uvicorn", "src.site1.main:app", "--host", "0.0.0.0", "--port", "8001"]
