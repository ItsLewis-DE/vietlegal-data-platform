#!/bin/sh
# Airflow's optional-provider constraint pins pyarrow 18; Bronze requires >=22.
# Keep every other official constraint and pin pyarrow in requirements.in.
set -eu
ingestion_constraints=$(mktemp)
trap 'rm -f "$ingestion_constraints"' EXIT HUP INT TERM
sed '/^pyarrow==/d' docker/airflow/constraints-3.12.txt > "$ingestion_constraints"
uv pip compile docker/airflow/requirements.in \
    --constraint "$ingestion_constraints" --python-version 3.12 \
    --generate-hashes --output-file docker/airflow/requirements.lock \
    --custom-compile-command 'sh docker/airflow/compile-lock.sh' --quiet
# Keep generated provenance comments reproducible instead of a random temp path.
sed -i "s|$ingestion_constraints|docker/airflow/constraints-3.12.txt|g" docker/airflow/requirements.lock
