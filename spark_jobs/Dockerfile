FROM eclipse-temurin:17-jre-jammy

ENV DEBIAN_FRONTEND=noninteractive \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /tmp
COPY requirements-spark.txt requirements-core.txt /tmp/
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt

COPY spark_jobs/warmup_jars.py /tmp/warmup_jars.py
RUN python3 /tmp/warmup_jars.py

WORKDIR /workspace
COPY common /workspace/common
COPY spark_jobs /workspace/spark_jobs
COPY models /workspace/models

CMD ["python3", "-u", "spark_jobs/streaming_job.py"]
