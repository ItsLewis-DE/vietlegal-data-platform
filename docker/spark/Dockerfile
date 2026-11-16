FROM python:3.12-slim-bookworm@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_CONF_DIR=/opt/spark/conf \
    PYSPARK_PYTHON=/usr/local/bin/python
COPY docker/spark/requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.lock
COPY docker/spark/install_jars.py docker/spark/jars.lock.json /opt/spark/runtime/
RUN python /opt/spark/runtime/install_jars.py \
    && useradd --uid 10001 --create-home spark \
    && mkdir -p /opt/spark/work \
    && chown spark:spark /opt/spark/work
COPY orchestration/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY orchestration/jobs /opt/spark/jobs
COPY pyproject.toml /opt/rag-office/app/pyproject.toml
COPY bronze /opt/rag-office/app/bronze
COPY silver /opt/rag-office/app/silver
COPY orchestration /opt/rag-office/app/orchestration
RUN pip install --no-deps --no-build-isolation /opt/rag-office/app
ENV RAG_APP_ROOT=/opt/rag-office/app
USER spark
WORKDIR /opt/spark/work
ENTRYPOINT ["spark-submit"]
CMD ["/opt/spark/jobs/runtime_smoke.py"]
