FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps \
    curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"

WORKDIR /workspace

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-resolve Kafka, Delta Lake, and ADLS Gen2 (ABFS) JARs at build time
# so Master, Workers, and Driver start without runtime Maven downloads.
RUN printf 'from pyspark.sql import SparkSession\nSparkSession.builder.master("local[1]").getOrCreate().stop()\n' > /tmp/warmup.py \
    && spark-submit \
        --master "local[1]" \
        --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-azure:3.3.4" \
        --conf "spark.jars.ivy=/tmp/.ivy2" \
        /tmp/warmup.py \
    && python -c "import pyspark, pathlib; jars_dir = pathlib.Path(pyspark.__file__).parent / 'jars'; ivy_jars = list(pathlib.Path('/tmp/.ivy2/jars').glob('*.jar')); assert len(ivy_jars) > 0, 'No JARs resolved'; [p.replace(jars_dir / p.name) for p in ivy_jars if not (jars_dir / p.name).exists()]; print(f'Bundled {len(ivy_jars)} dependency JARs')" \
    && rm -rf /tmp/.ivy2 /tmp/warmup.py

COPY common.py .
COPY spark_processor.py .
COPY maintenance.py .

CMD ["python", "-u", "spark_processor.py"]
