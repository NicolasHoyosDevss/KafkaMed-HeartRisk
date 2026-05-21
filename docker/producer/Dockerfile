FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY docker/producer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY src/producer.py .

ENTRYPOINT ["python", "producer.py"]
