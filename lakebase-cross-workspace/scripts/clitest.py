"""Run one Databricks CLI command and record the outcome as evidence.

Usage: python3 -I clitest.py <label> <cli args...>
Example: python3 -I clitest.py T1c-prod-browse schemas list <lakebase_catalog> --profile <prod-profile>
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

label, args = sys.argv[1], sys.argv[2:]
evdir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "evidence")
started = datetime.now(timezone.utc)
p = subprocess.run(["databricks", *args, "-o", "json"], capture_output=True, text=True, timeout=240)
ok = p.returncode == 0
out = p.stdout.strip()
try:
    parsed = json.loads(out) if out else None
except Exception:
    parsed = out[:3000]
names = [x.get("full_name") or x.get("name") for x in parsed] if isinstance(parsed, list) else None
rec = {"label": label, "cmd": "databricks " + " ".join(args), "started_utc": started.isoformat(timespec="seconds"),
       "ok": ok, "names": names, "stderr": p.stderr.strip()[:1500]}
with open(os.path.join(evdir, f"{started.strftime('%Y%m%dT%H%M%SZ')}_{label}.json"), "w") as f:
    json.dump(rec, f, indent=2)
print(f"[{label}] {'OK' if ok else 'FAILED'} -> {names if ok else rec['stderr'].splitlines()[0][:220] if rec['stderr'] else ''}")
