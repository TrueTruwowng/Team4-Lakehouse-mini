FROM python:3.11-slim-bullseye AS python-runtime

FROM tabulario/spark-iceberg:3.5.5_1.8.1

USER root
COPY --from=python-runtime /usr/local/ /usr/local/
RUN ln -sf /usr/local/bin/python3.11 /usr/local/bin/python \
    && ln -sf /usr/local/bin/python3.11 /usr/local/bin/python3 \
    && python3.11 -m pip install --no-cache-dir \
      pandas==2.2.3 \
      pyarrow==18.0.0 \
      py4j==0.10.9.7

ENV PYSPARK_PYTHON=/usr/local/bin/python3.11
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11
