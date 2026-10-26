FROM python:3.11-slim

WORKDIR /app

RUN python -m pip install --no-cache-dir pandas pyarrow kafka-python-ng

COPY apps/simulator/ /app/apps/simulator/

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "/app/apps/simulator/kafka_replay.py"]

