FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /workspace

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN groupadd --system app && \
    useradd --system --gid app --home-dir /workspace app && \
    mkdir -p /data && \
    chown -R app:app /workspace /data

COPY --chown=app:app iot_hub_bridge.py .

USER app

CMD ["python", "-u", "iot_hub_bridge.py"]
