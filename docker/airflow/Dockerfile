# docker/airflow/Dockerfile
# Custom Airflow image for ECS — extends official image with project dependencies

FROM apache/airflow:2.9.2-python3.11

USER root

# System deps for PySpark and Great Expectations
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless \
    curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy DAGs and pipeline code into the image
# In production, DAGs are synced from S3 via airflow.cfg dag_folder setting
# This COPY is for local dev / CI validation
COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/
COPY --chown=airflow:root airflow/plugins/ /opt/airflow/plugins/
COPY --chown=airflow:root pipelines/ /opt/airflow/pipelines/
COPY --chown=airflow:root sql/ /opt/airflow/sql/

# Great Expectations project config
COPY --chown=airflow:root pipelines/quality/great_expectations.yml \
    /opt/airflow/pipelines/quality/great_expectations.yml

WORKDIR /opt/airflow

HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1
