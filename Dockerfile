FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    NOTIFICATION_HOST=0.0.0.0 \
    NOTIFICATION_DB_PATH=/data/notifications.db

WORKDIR /app
COPY notification_service ./notification_service

RUN useradd --create-home --uid 10001 app && mkdir /data && chown app:app /data
USER app

EXPOSE 8080
VOLUME ["/data"]
CMD ["python", "-m", "notification_service"]

