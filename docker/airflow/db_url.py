"""Resolve Airflow's DB URL for services, healthchecks and docker compose exec."""
import os
from urllib.parse import quote

password = quote(os.environ["AIRFLOW_DB_PASSWORD"], safe="")
print(f"postgresql+psycopg2://airflow:{password}@postgres:5432/airflow", end="")
