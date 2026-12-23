# Operational Data Pipeline - batch image.
# Includes a JRE so the PySpark stage runs in-container.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    JAVA_HOME=/opt/java \
    PYSPARK_PYTHON=python

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && mkdir -p /opt/java \
 && curl -sL "https://api.adoptium.net/v3/binary/latest/17/ga/linux/x64/jre/hotspot/normal/eclipse" \
      | tar xz -C /opt/java --strip-components=1 \
 && apt-get purge -y curl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/
COPY dbt_project/ dbt_project/
COPY run_pipeline.py .

# Data, warehouse and outputs are expected to be mounted volumes.
VOLUME ["/app/data", "/app/warehouse", "/app/outputs"]

CMD ["python", "run_pipeline.py"]
