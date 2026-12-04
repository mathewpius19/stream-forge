FROM maven:3.9-eclipse-temurin-17 AS connectors
WORKDIR /build
COPY pom.xml .
RUN mvn -B dependency:copy-dependencies -DoutputDirectory=/build/jars

FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/stream-forge
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=connectors /build/jars/ /usr/local/lib/python3.12/site-packages/pyspark/jars/
COPY app/ app/
COPY sql/ sql/
COPY tests/ tests/
ENV PYTHONPATH=/opt/stream-forge PYSPARK_PYTHON=python3 TZ=UTC PYTHONUNBUFFERED=1
CMD ["python", "-m", "app.pipeline", "ingest"]
