"""Run one SQL statement on a serverless SQL warehouse and record the outcome as evidence.

Usage: python3 -I sqltest.py <profile> <warehouse_id> <label> "<sql>"
Writes ../evidence/<timestamp>_<label>.json and prints a one-line summary.
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

profile, warehouse, label, sql = sys.argv[1:5]
here = os.path.dirname(os.path.abspath(__file__))
evdir = os.path.join(here, "..", "evidence")
os.makedirs(evdir, exist_ok=True)

body = {"warehouse_id": warehouse, "statement": sql, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"}
started = datetime.now(timezone.utc)
p = subprocess.run(
    ["databricks", "api", "post", "/api/2.0/sql/statements", "--profile", profile, "--json", json.dumps(body)],
    capture_output=True, text=True, timeout=180,
)
try:
    r = json.loads(p.stdout)
except Exception:
    r = {"raw_stdout": p.stdout[-2000:], "raw_stderr": p.stderr[-2000:]}

# Poll if still running
sid = r.get("statement_id")
while sid and r.get("status", {}).get("state") in ("PENDING", "RUNNING"):
    q = subprocess.run(["databricks", "api", "get", f"/api/2.0/sql/statements/{sid}", "--profile", profile],
                       capture_output=True, text=True, timeout=120)
    r = json.loads(q.stdout)

state = r.get("status", {}).get("state", "CLIENT_ERROR")
err = r.get("status", {}).get("error", {}).get("message") or r.get("raw_stderr") or ""
rows = r.get("result", {}).get("data_array")
record = {
    "label": label, "profile": profile, "warehouse_id": warehouse, "sql": sql,
    "started_utc": started.isoformat(timespec="seconds"), "state": state,
    "error": err[:1500], "rows": rows[:20] if rows else rows, "statement_id": sid,
}
fn = os.path.join(evdir, f"{started.strftime('%Y%m%dT%H%M%SZ')}_{label}.json")
with open(fn, "w") as f:
    json.dump(record, f, indent=2)
summary = rows[:3] if rows else err.split("\n")[0][:220]
print(f"[{label}] {profile}: {state} -> {summary}")
