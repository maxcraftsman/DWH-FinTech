"""Register/update CDC configuration without writing credentials to the repo."""
import json
import os
import urllib.request
from pathlib import Path

config = json.loads(Path("debezium/postgres-connector.json").read_text())
config["config"]["database.password"] = os.environ["DEMO_DB_PASSWORD"]
url = "http://localhost:8083/connectors/" + config["name"] + "/config"
request = urllib.request.Request(url, json.dumps(config["config"]).encode(),
    {"Content-Type": "application/json"}, method="PUT")
with urllib.request.urlopen(request, timeout=30) as response:
    print("CDC registration:", response.status)
