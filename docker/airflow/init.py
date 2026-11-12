"""Initialize only Airflow's credentials and metadata database."""
import json
import os
from pathlib import Path
import subprocess

path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
path.parent.mkdir(parents=True, exist_ok=True)
temporary = path.with_suffix(".tmp")
temporary.write_text(json.dumps({os.environ["AIRFLOW_ADMIN_USER"]: os.environ["AIRFLOW_ADMIN_PASSWORD"]}))
temporary.chmod(0o600)
temporary.replace(path)
subprocess.run(["airflow", "db", "migrate"], check=True)
