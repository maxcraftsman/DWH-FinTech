"""Регрессионные проверки подготовки локальных секретов."""
import base64
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "setup_env.py"


class SetupEnvTests(unittest.TestCase):
    def run_setup(self, directory):
        subprocess.run([sys.executable, str(SCRIPT)], cwd=directory,
                       check=True, capture_output=True, text=True, timeout=15)

    def test_create_and_preserve_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            self.run_setup(directory)
            original = path.read_text()
            values = dict(line.split("=", 1) for line in original.splitlines())
            self.assertEqual(len(values["DEMO_DB_PASSWORD"]), 48)
            self.assertEqual(len(values["DEMO_APP_SECRET"]), 64)
            self.assertEqual(len(base64.urlsafe_b64decode(values["AIRFLOW_FERNET_KEY"])), 32)
            self.assertEqual(values["OM_JWT_TOKEN"], "")
            self.run_setup(directory)
            self.assertEqual(path.read_text(), original)

    def test_complete_existing_env(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("# existing\nDEMO_DB_PASSWORD=keep-me\nOM_JWT_TOKEN=existing-token\nOTHER=value\n")
            self.run_setup(directory)
            result = path.read_text()
            for line in ("# existing", "DEMO_DB_PASSWORD=keep-me", "OM_JWT_TOKEN=existing-token", "OTHER=value"):
                self.assertIn(line, result.splitlines())
            self.assertIn("DEMO_APP_SECRET=", result)
            self.assertIn("AIRFLOW_FERNET_KEY=", result)


if __name__ == "__main__":
    unittest.main()
