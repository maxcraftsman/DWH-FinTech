"""Measure local end-to-end CDC/stream latency using synthetic threshold alerts."""
import argparse
import json
import os
import time
import uuid
import urllib.request
import urllib.parse
import psycopg2

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=1000)
    p.add_argument("--timeout", type=int, default=180)
    args = p.parse_args()
    if not 1 <= args.count <= 100000 or args.timeout < 1:
        p.error("count must be 1..100000 and timeout positive")
    password = os.environ["DEMO_DB_PASSWORD"]
    run = "bench-" + uuid.uuid4().hex
    start = time.monotonic()
    with psycopg2.connect(host="localhost", dbname="oltp_core", user="admin", password=password) as conn:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO clients(client_id,full_name,card_number) VALUES (%s,'Synthetic Benchmark','0000000000000000')", (run,))
            cur.execute("INSERT INTO transactions(transaction_id,client_id,amount,currency,status) SELECT %s || '-' || n,%s,120001,'RUB','APPROVED' FROM generate_series(1,%s) n", (run,run,args.count))
    committed = time.monotonic()
    query = "SELECT count() FROM analytics.fraud_alerts WHERE client_id = '" + run + "'"
    url = "http://localhost:8123/?" + urllib.parse.urlencode({"query": query})
    seen = 0
    while time.monotonic() - committed < args.timeout:
        request = urllib.request.Request(url, headers={"X-ClickHouse-User":"admin","X-ClickHouse-Key":password})
        with urllib.request.urlopen(request, timeout=10) as response:
            seen = int(response.read())
        if seen >= args.count:
            break
        time.sleep(1)
    elapsed = time.monotonic() - committed
    print(json.dumps({"run":run,"expected":args.count,"received":seen,
                      "insert_seconds":round(committed-start,3),
                      "post_commit_seconds":round(elapsed,3),
                      "observed_alerts_per_second":round(seen/max(elapsed,0.001),2),
                      "complete":seen == args.count}, indent=2))
    if seen != args.count:
        raise SystemExit(1)

if __name__ == "__main__":
    main()
