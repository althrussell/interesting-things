# Databricks notebook source
# Dev egress check: is serverless egress actually restricted in this workspace, and can
# serverless (notebook/job) compute still read BA's Lakebase catalog?
import json, socket, time, urllib.request

results = {"ran_at_epoch": int(time.time())}
for name, url in [("internet_pypi", "https://pypi.org/simple/"), ("internet_example", "https://example.com/")]:
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            results[name] = {"ok": True, "status": r.status}
    except Exception as e:
        results[name] = {"ok": False, "error": f"{type(e).__name__}: {str(e)[:200]}"}

host = dbutils.widgets.get("lakebase_host")    # ep-<id>.database.<region>.cloud.databricks.com
try:
    results["lakebase_dns"] = socket.gethostbyname(host)
except Exception as e:
    results["lakebase_dns"] = f"dns error: {e}"

try:
    n = spark.sql(f"SELECT count(*) AS n FROM {dbutils.widgets.get('lakebase_table')}").collect()[0]["n"]
    results["uc_lakebase_read_serverless_job"] = {"ok": True, "rows": n}
except Exception as e:
    results["uc_lakebase_read_serverless_job"] = {"ok": False, "error": f"{type(e).__name__}: {str(e)[:400]}"}

print("RESULTS_JSON=" + json.dumps(results))
dbutils.notebook.exit(json.dumps(results))
