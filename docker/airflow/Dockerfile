FROM apache/airflow:3.1.8-python3.12@sha256:740da888bf8367e75e6db8c8cd62c4d7b4e6744cdf0e9b53bf4467458f8dadab

USER root
RUN mkdir -p /opt/airflow/state /opt/airflow/logs \
    && chown -R airflow:root /opt/airflow/state /opt/airflow/logs
COPY --chown=airflow:root docker/airflow/requirements.lock /tmp/requirements.lock
USER airflow
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.lock && pip check
COPY --chown=airflow:root docker/airflow/db_url.py docker/airflow/init.py /opt/rag-office/runtime/
COPY --chown=airflow:root orchestration/dags /opt/airflow/dags
COPY --chown=airflow:root pyproject.toml /opt/rag-office/app/pyproject.toml
COPY --chown=airflow:root bronze /opt/rag-office/app/bronze
COPY --chown=airflow:root silver /opt/rag-office/app/silver
COPY --chown=airflow:root orchestration /opt/rag-office/app/orchestration
COPY --chown=airflow:root configs /opt/rag-office/app/configs
RUN pip install --no-deps --no-build-isolation /opt/rag-office/app
ENV RAG_APP_ROOT=/opt/rag-office/app
WORKDIR /opt/airflow
