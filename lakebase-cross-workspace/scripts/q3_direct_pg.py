# Databricks notebook source
# Q3 validation: a serverless job in PROD connects straight to BA's Lakebase over Postgres,
# authenticating with OAuth (no static password).
#  A) Token minted by the OWNING (BA) workspace for a service principal -> expected to work
#     (subject to the cross-workspace network policy).
#  B) Token requested from the CALLING (PROD) workspace for BA's endpoint -> expected to fail
#     (Lakebase OAuth tokens are workspace-scoped).
import json, socket, time, traceback
import psycopg
from databricks.sdk import WorkspaceClient

BA_HOST = dbutils.widgets.get("ba_host")        # https://<ba-workspace-url>
ENDPOINT = dbutils.widgets.get("endpoint")      # projects/<p>/branches/<b>/endpoints/<e>
SCOPE = dbutils.widgets.get("secret_scope")     # holds reader-sp-client-id and reader-sp-secret
DBNAME = "databricks_postgres"
client_id = dbutils.secrets.get(SCOPE, "reader-sp-client-id")
client_secret = dbutils.secrets.get(SCOPE, "reader-sp-secret")
results = {"ran_at_epoch": int(time.time()), "endpoint": ENDPOINT}

# A) OAuth token from the owning workspace
try:
    ba = WorkspaceClient(host=BA_HOST, client_id=client_id, client_secret=client_secret)
    ep = ba.postgres.get_endpoint(name=ENDPOINT)
    pghost = ep.status.hosts.host
    tok = ba.postgres.generate_database_credential(endpoint=ENDPOINT)
    results["A_token_minted_by_BA"] = {"ok": True, "expire_time": str(tok.expire_time), "pghost": pghost}
    try:
        results["A_dns"] = socket.gethostbyname(pghost)
    except Exception as e:
        results["A_dns"] = f"dns error: {e}"
    t0 = time.time()
    with psycopg.connect(host=pghost, dbname=DBNAME, user=client_id, password=tok.token,
                         sslmode="require", connect_timeout=15) as c, c.cursor() as cur:
        cur.execute("SELECT count(*), max(id) FROM app.events")
        n, mx = cur.fetchone()
        cur.execute("SELECT current_user, inet_server_addr()::text")
        who, srv = cur.fetchone()
    results["A_postgres_query"] = {"ok": True, "rows": n, "max_id": mx, "current_user": who,
                                   "server_addr": srv, "connect_and_query_ms": int((time.time() - t0) * 1000)}
except Exception as e:
    results.setdefault("A_postgres_query", {"ok": False, "error": f"{type(e).__name__}: {str(e)[:600]}"})

# B) Token requested from the calling (PROD) workspace for BA's endpoint
try:
    prod = WorkspaceClient()  # job's own workspace identity
    tok_b = prod.postgres.generate_database_credential(endpoint=ENDPOINT)
    results["B_token_minted_by_PROD"] = {"ok": True, "note": "unexpected: token issued", "expire_time": str(tok_b.expire_time)}
except Exception as e:
    results["B_token_minted_by_PROD"] = {"ok": False, "error": f"{type(e).__name__}: {str(e)[:400]}"}

print("RESULTS_JSON=" + json.dumps(results, default=str))
dbutils.notebook.exit(json.dumps(results, default=str))
