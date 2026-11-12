"""Fill missing local settings without exposing credentials or replacing values."""
import base64
import os
from pathlib import Path
import secrets
import stat

root = Path(__file__).resolve().parents[1]
path = root / '.env'
if not path.exists():
    path.write_text((root / '.env.example').read_text())
content = path.read_text()
existing = {}
for line in content.splitlines():
    if line and not line.lstrip().startswith('#') and '=' in line:
        key, value = line.split('=', 1)
        existing[key.strip()] = value.strip().strip('\"\'')
defaults = {
    'MINIO_SILVER_USER': 'rag-silver', 'MINIO_GOLD_USER': 'rag-gold',
    'MINIO_SILVER_BUCKET': 'silver', 'MINIO_GOLD_BUCKET': 'gold', 'MINIO_OPS_BUCKET': 'ops',
    'POSTGRES_PORT': '55432', 'AIRFLOW_PORT': '8080', 'AIRFLOW_ADMIN_USER': 'admin',
    'SPARK_IMAGE': 'rag-office-spark:4.1.1', 'RAG_DOCKER_NETWORK': 'rag-office_default',
}
for key in [
    'MINIO_ROOT_PASSWORD', 'MINIO_SILVER_PASSWORD', 'MINIO_GOLD_PASSWORD',
    'POSTGRES_PASSWORD', 'AIRFLOW_DB_PASSWORD', 'SILVER_DB_PASSWORD',
    'GOLD_DB_PASSWORD', 'READER_DB_PASSWORD', 'CHECKPOINT_DB_PASSWORD',
    'AIRFLOW_ADMIN_PASSWORD', 'AIRFLOW_JWT_SECRET',
]:
    defaults[key] = secrets.token_hex(24)
defaults['AIRFLOW_FERNET_KEY'] = base64.urlsafe_b64encode(os.urandom(32)).decode()
socket = Path('/var/run/docker.sock')
if socket.exists() and stat.S_ISSOCK(socket.stat().st_mode):
    defaults['DOCKER_GID'] = str(socket.stat().st_gid)
for key, value in defaults.items():
    # Preserve every existing nonempty value, including existing MinIO credentials.
    if existing.get(key):
        continue
    lines = content.splitlines()
    replacement = f'{key}={value}'
    if key in existing:
        lines = [replacement if line.split('=', 1)[0].strip() == key else line for line in lines]
    else:
        lines.append(replacement)
    content = '\n'.join(lines) + '\n'
path.write_text(content)
path.chmod(0o600)
print('Local .env prepared; existing values preserved. No credentials printed.')
if not existing.get('DOCKER_GID') and 'DOCKER_GID' not in defaults:
    print('Docker socket not found; configure DOCKER_GID before starting the scheduler.')
