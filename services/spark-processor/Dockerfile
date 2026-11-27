FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

WORKDIR /workspace

# Install PySpark separately to preserve its Docker cache layer
RUN pip install --no-cache-dir pyspark==3.5.5

# Install Azure dependencies separately
RUN pip install --no-cache-dir \
    "azure-storage-blob>=12.24,<13" \
    "azure-identity>=1.17,<2"

COPY spark_processor.py .
COPY common.py .

CMD ["python", "-u", "spark_processor.py"]
