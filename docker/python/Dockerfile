# Image légère (sans Java) : générateur/producteur, injection de fraudes,
# tableau de bord Streamlit, client Cassandra.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC PYTHONPATH=/opt/paytanja
COPY docker/python/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /opt/paytanja
