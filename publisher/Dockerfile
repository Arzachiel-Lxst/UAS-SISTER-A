FROM python:3.11-slim

WORKDIR /app

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY publisher.py .

# Create non-root user
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

# Default command - use environment variable for target URL
CMD ["python", "publisher.py", "--mode", "continuous", "--duration", "300", "--target", "http://aggregator:8080"]
