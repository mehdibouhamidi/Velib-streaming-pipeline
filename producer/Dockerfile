# Producer GBFS -> Kafka
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HEARTBEAT_FILE=/tmp/heartbeat

WORKDIR /app

# Dépendances d'abord : cette couche reste en cache tant que requirements.txt ne change pas
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY velib_producer ./velib_producer

# Le process ne tourne pas en root
RUN useradd --system --uid 10001 --no-create-home app
USER app

# Sain si la boucle principale a battu il y a moins de 300 s (voir velib_producer/health.py)
HEALTHCHECK --interval=30s --timeout=5s --start-period=120s --retries=3 \
    CMD ["python", "-m", "velib_producer.health", "300"]

# Forme exec : python est le PID 1 et reçoit directement le SIGTERM de docker stop
CMD ["python", "-m", "velib_producer"]
