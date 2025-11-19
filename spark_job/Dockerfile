FROM apache/spark:latest
ENV PYTHONUNBUFFERED=1

USER root
WORKDIR /app
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt