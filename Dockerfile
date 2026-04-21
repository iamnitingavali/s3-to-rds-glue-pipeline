# Use official Python 3.11 slim image (smaller than full image, saves space)
FROM python:3.11-slim

# Set working directory inside the container
WORKDIR /app

# Copy requirements first (Docker layer caching — only reinstalls if requirements change)
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy the Python script
COPY app.py .

# Run the script when the container starts
CMD ["python", "app.py"]