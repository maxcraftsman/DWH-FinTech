"""Сквозные проверки на отдельном демонстрационном стенде.

Добавляет синтетические записи и перезапускает Spark; не удаляет данные.
Запускать только с явным --disposable на тестовом окружении.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run(*args, timeout=600):
    subprocess.run(args, cwd=ROOT, check=True, timeout=timeout)


def wait_for(label, check, timeout=300):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            if check():
                print("OK:", label, flush=True)
                return
        except Exception as exc:
            last_error = type(exc).__name__
        time.sleep(3)
    raise RuntimeError(f"Таймаут: {label}; последняя ошибка: {last_error}")


def env_values():
    result = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.lstrip().startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            result[key.strip()] = value.strip()
    return result


def get_json(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def core(password):
    import psycopg2

    def pg(sql, params=(), database="oltp_core"):
        with psycopg2.connect(host="localhost", dbname=database, user="admin",
                              password=password, connect_timeout=5,
                              options="-c statement_timeout=15000") as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, params)
                return cursor.fetchall() if cursor.description else None

    def alerts(client):
        query = ("SELECT transaction_id FROM analytics.fraud_alerts WHERE client_id = '"
                 + client + "' ORDER BY transaction_id FORMAT JSONEachRow")
        url = "http://localhost:8123/?" + urllib.parse.urlencode({"query": query})
        request = urllib.request.Request(url, headers={"X-ClickHouse-User": "admin", "X-ClickHouse-Key": password})
        with urllib.request.urlopen(request, timeout=10) as response:
            return [json.loads(line)["transaction_id"] for line in response if line.strip()]

    def cdc_ready():
        status = get_json("http://localhost:8083/connectors/fintech-postgres-connector/status")
        return (status["connector"]["state"] == "RUNNING" and bool(status["tasks"])
                and all(task["state"] == "RUNNING" for task in status["tasks"]))

    wait_for("PostgreSQL", lambda: pg("SELECT 1") == [(1,)])
    wait_for("Debezium connector/task RUNNING", cdc_ready)
    client = "e2e-" + uuid.uuid4().hex
    pg("INSERT INTO clients(client_id,full_name,card_number,credit_limit,kyc_status) VALUES (%s,'Synthetic Test','0000000000000000',100000,'VERIFIED')", (client,))

    def insert(suffix, amount, status="APPROVED"):
        tx = client + "-" + suffix
        pg("INSERT INTO transactions(transaction_id,client_id,amount,currency,status) VALUES (%s,%s,%s,'RUB',%s)",
           (tx, client, amount, status))
        return tx

    low = insert("low", 100000)
    first = insert("high", 120001)
    wait_for("CDC → Kafka → Spark → ClickHouse", lambda: first in alerts(client), timeout=600)
    assert alerts(client) == [first], "Пороговое правило нарушено"

    # Записи поступают во время остановки Spark и должны быть прочитаны после запуска.
    run("docker", "compose", "stop", "spark-streaming", timeout=120)
    try:
        second = insert("restart", 140001)
    finally:
        # Не удаляем checkpoint и тома. Повторный запуск использует сохранённое состояние.
        run("docker", "compose", "start", "spark-streaming", timeout=120)
    expected = sorted([first, second])
    wait_for("Восстановление Spark после остановки", lambda: alerts(client) == expected, timeout=600)
    assert low not in alerts(client)

    # Airflow исполняет настоящий DAG, а не имитацию операторов.
    logical_date = datetime.now(timezone.utc).isoformat()
    run("docker", "compose", "exec", "-T", "airflow-scheduler", "airflow", "dags",
        "test", "fintech_dwh_batch_and_dq_pipeline", logical_date, timeout=900)
    rows = pg("SELECT transaction_id,amount FROM analytics_ods.stg_transactions WHERE client_id=%s ORDER BY transaction_id",
              (client,), "dwh")
    assert rows == sorted([(low, Decimal("100000")), (first, Decimal("120001")), (second, Decimal("140001"))]), rows
    snapshots = pg("SELECT credit_limit FROM dds.snp_clients WHERE client_id=%s AND dbt_valid_to IS NULL", (client,), "dwh")
    assert snapshots == [(Decimal("100000"),)], snapshots
    pg("UPDATE clients SET credit_limit=200000 WHERE client_id=%s", (client,))
    run("make", "test-dq", timeout=900)
    snapshots = pg("SELECT credit_limit, dbt_valid_to IS NULL FROM dds.snp_clients WHERE client_id=%s ORDER BY dbt_valid_from", (client,), "dwh")
    assert snapshots == [(Decimal("100000"), False), (Decimal("200000"), True)], snapshots
    print("OK: Airflow, dbt, DQ, reconciliation, SCD2", flush=True)


def bi():
    wait_for("Superset health", lambda: urllib.request.urlopen("http://localhost:8088/health", timeout=5).status == 200, timeout=600)
    run("make", "import-dashboards", timeout=300)
    # Повторный импорт проверяет сценарий обновления уже существующих графиков.
    run("make", "import-dashboards", timeout=300)
    with (ROOT / "tests" / "verify_superset.py").open("rb") as source:
        subprocess.run(["docker", "compose", "exec", "-T", "superset", "python", "-"],
                       stdin=source, cwd=ROOT, check=True, timeout=120)
    print("OK: импорт, публикация и подключения Superset", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", action="store_true", help="Подтверждение отдельного тестового окружения")
    parser.add_argument("--section", choices=["core", "bi", "all"], default="all")
    args = parser.parse_args()
    if not args.disposable:
        parser.error("Требуется --disposable: тест добавляет данные и перезапускает Spark")
    values = env_values()
    password = values["DEMO_DB_PASSWORD"]
    os.environ["DEMO_DB_PASSWORD"] = password
    if args.section in ("core", "all"):
        core(password)
    if args.section in ("bi", "all"):
        bi()


if __name__ == "__main__":
    main()
