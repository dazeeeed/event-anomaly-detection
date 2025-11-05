FROM python:3.11-slim

WORKDIR /app

# Copy the requirements file first to leverage Docker layer caching
COPY requirements.txt /app/

RUN pip install --no-cache-dir -r requirements.txt

COPY app /app/app

# Set the default command to run the main script
CMD ["python", "app/main.py"]