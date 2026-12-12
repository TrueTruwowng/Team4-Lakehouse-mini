FROM eclipse-temurin:17-jre-jammy AS java-runtime

FROM apache/airflow:3.4.0-python3.11

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.11

USER root
COPY --from=java-runtime /opt/java/openjdk /opt/java/openjdk
RUN mkdir -p /opt/airflow/ivy \
    && chown airflow:root /opt/airflow/ivy

ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements.txt \
    && python -c "import os, pyspark; print('python package versions: pyspark='+pyspark.__version__); os.symlink(os.path.dirname(pyspark.__file__), '/home/airflow/spark')"

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

USER airflow
ENV SPARK_HOME=/home/airflow/spark
ENV PATH="/home/airflow/spark/bin:${PATH}"

COPY --chown=airflow:root scripts/worker-entrypoint.sh /opt/airflow/worker-entrypoint.sh
USER root
RUN chmod 0755 /opt/airflow/worker-entrypoint.sh

# Docker CLI + Compose plugin để runner Silver/Gold (tools/dbt/run_dbt.py) gọi `docker run`
# và `docker compose` qua docker.sock của host. Ghim đúng bản của daemon Docker Desktop (29.9.2, Compose v5.6.1)
# để client/daemon không lệch API. Chỉ dùng cho lab một máy: docker.sock tương đương quyền root trên host.
COPY --from=docker:29.9.2-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:29.9.2-cli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
USER airflow
