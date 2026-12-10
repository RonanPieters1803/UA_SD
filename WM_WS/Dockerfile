FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install --no-cache-dir requests urllib3 cryptography kafka-python
COPY WM_WS_M.py WM_WS_E.py ./