"""Generate demo secrets once; never overwrite existing credentials."""
import base64
import os
import secrets
from pathlib import Path

path = Path(".env")
if path.exists():
    raise SystemExit(".env exists; preserve it or rename it before generating new demo credentials")
contents = ("DEMO_DB_PASSWORD=" + secrets.token_hex(24) + "\n"
            "DEMO_APP_SECRET=" + secrets.token_hex(32) + "\n"
            "AIRFLOW_FERNET_KEY=" + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode() + "\n"
            "OM_JWT_TOKEN=\n")
fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
with os.fdopen(fd, "w") as out:
    out.write(contents)
print("Created .env with unique local-demo credentials")
