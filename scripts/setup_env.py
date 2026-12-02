"""Create or complete local demo credentials without overwriting existing values."""
import base64
import os
import secrets
from pathlib import Path

path = Path(".env")
existing = {}
lines = []
if path.exists():
    lines = path.read_text(encoding="utf-8").splitlines()
    for line in lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and "=" in stripped:
            key, value = stripped.split("=", 1)
            existing[key.strip()] = value

required = {
    "DEMO_DB_PASSWORD": lambda: secrets.token_hex(24),
    "DEMO_APP_SECRET": lambda: secrets.token_hex(32),
    "AIRFLOW_FERNET_KEY": lambda: base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
    "OM_JWT_TOKEN": lambda: "",
}
missing = [key for key in required if not existing.get(key, "").strip()]
if not missing:
    print(".env already has all required values; existing credentials were preserved.")
else:
    for key in missing:
        existing[key] = required[key]()
    # Keep existing comments and unrelated settings; replace required entries in-place.
    output = []
    written = set()
    for line in lines:
        stripped = line.strip()
        key = stripped.split("=", 1)[0].strip() if stripped and not stripped.startswith("#") and "=" in stripped else None
        if key in required:
            if key not in written:
                output.append(f"{key}={existing[key]}")
                written.add(key)
        else:
            output.append(line)
    for key in required:
        if key not in written:
            output.append(f"{key}={existing[key]}")
    fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(output).rstrip("\n") + "\n")
    try:
        path.chmod(0o600)
    except OSError:
        pass
    print("Completed missing .env values; existing credentials were preserved.")
print("Provide OM_JWT_TOKEN from an OpenMetadata bot before running metadata ingestion.")
