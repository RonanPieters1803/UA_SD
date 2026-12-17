# Dockerfile CENTRAL
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py .
RUN mkdir -p /app/data
ENV DB_PATH=/app/data/wm_central.db
ENV SOCKET_PORT=5000
ENV SOCKET_SSL=1
ENV CERT_DIR=/app/data/certs
EXPOSE 5000
CMD ["python", "WM_Central.py"]