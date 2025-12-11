FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application files
COPY replicate.py .
COPY config.json .

# Create directory for logs and position file
RUN mkdir -p /app/data && chmod 755 /app/data

# Run the replicator
CMD ["python", "replicate.py", "config.json"]
