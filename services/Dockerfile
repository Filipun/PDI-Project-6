# One image for all Python services; docker-compose.yml picks the module to run.
FROM python:3.12-slim
WORKDIR /app
COPY services/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/ /app/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
