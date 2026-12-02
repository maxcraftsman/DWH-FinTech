"""Bounded partition-local HTTP inserts. Errors propagate for Spark retry."""
import json
import urllib.parse
import urllib.request

def write_partition(rows, password, chunk_size=500):
    if chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    query = urllib.parse.urlencode({"query": "INSERT INTO analytics.fraud_alerts_raw FORMAT JSONEachRow"})
    url = "http://clickhouse:8123/?" + query
    def send(chunk):
        request = urllib.request.Request(url, data=("\n".join(chunk)+"\n").encode(),
            headers={"X-ClickHouse-User": "admin", "X-ClickHouse-Key": password,
                     "Content-Type": "application/x-ndjson"}, method="POST")
        with urllib.request.urlopen(request, timeout=30) as response:
            response.read()
    chunk = []
    for row in rows:
        data = row.asDict() if hasattr(row, "asDict") else dict(row)
        data["event_time"] = data["event_time"].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        chunk.append(json.dumps(data, allow_nan=False))
        if len(chunk) == chunk_size:
            send(chunk)
            chunk = []
    if chunk:
        send(chunk)
