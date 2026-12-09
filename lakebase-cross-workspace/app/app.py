"""xws-ba-app: a minimal Databricks App that writes to Lakebase in its own (BA) workspace.

Used to validate that restricting Lakebase ingress does not affect the App, and that
App -> Lakebase traffic inside the owning workspace keeps working.
"""
import os
import socket
import time
from datetime import datetime, timezone

import psycopg
import uvicorn
from databricks.sdk import WorkspaceClient
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

app = FastAPI(title="xws-ba-app")
_w = WorkspaceClient()
_token = {"value": None, "at": 0.0}


def _password() -> str:
    # Lakebase OAuth tokens last 1 hour; refresh every 30 minutes.
    if _token["value"] is None or time.time() - _token["at"] > 1800:
        cred = _w.postgres.generate_database_credential(endpoint=os.environ["LAKEBASE_ENDPOINT"])
        _token["value"], _token["at"] = cred.token, time.time()
    return _token["value"]


def _pghost() -> str:
    if os.environ.get("PGHOST"):
        return os.environ["PGHOST"]
    ep = _w.postgres.get_endpoint(name=os.environ["LAKEBASE_ENDPOINT"])
    os.environ["PGHOST"] = ep.status.hosts.host
    return os.environ["PGHOST"]


def _conn():
    return psycopg.connect(
        host=_pghost(),
        port=int(os.environ.get("PGPORT", "5432")),
        dbname=os.environ.get("PGDATABASE", "databricks_postgres"),
        user=os.environ.get("PGUSER") or os.environ["DATABRICKS_CLIENT_ID"],
        password=_password(),
        sslmode=os.environ.get("PGSSLMODE", "require"),
        connect_timeout=10,
    )


def _init():
    with _conn() as c, c.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS app")
        cur.execute(
            """CREATE TABLE IF NOT EXISTS app.events (
                   id BIGSERIAL PRIMARY KEY,
                   source TEXT NOT NULL,
                   note TEXT,
                   created_at TIMESTAMPTZ NOT NULL DEFAULT now())"""
        )
        cur.execute("ALTER TABLE app.events REPLICA IDENTITY FULL")
        cur.execute("SELECT count(*) FROM app.events")
        if cur.fetchone()[0] == 0:
            cur.execute("INSERT INTO app.events (source, note) VALUES ('app', 'seed row written by xws-ba-app')")


@app.on_event("startup")
def startup():
    _init()


def _write(note: str):
    with _conn() as c, c.cursor() as cur:
        cur.execute("INSERT INTO app.events (source, note) VALUES ('app', %s) RETURNING id, created_at", (note,))
        rid, ts = cur.fetchone()
    return {"id": rid, "created_at": ts.isoformat()}


def _rows(limit: int = 10):
    with _conn() as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM app.events")
        total = cur.fetchone()[0]
        cur.execute("SELECT id, source, note, created_at FROM app.events ORDER BY id DESC LIMIT %s", (limit,))
        rows = [{"id": r[0], "source": r[1], "note": r[2], "created_at": r[3].isoformat()} for r in cur.fetchall()]
    return total, rows


@app.get("/api/health")
def health():
    try:
        total, _ = _rows(1)
        return {"app": "ok", "lakebase": "ok", "rows": total, "pghost": os.environ.get("PGHOST")}
    except Exception as e:  # report, don't hide
        return JSONResponse(status_code=503, content={"app": "ok", "lakebase": "error", "error": str(e)[:500]})


@app.post("/api/write")
def write(note: str = "written via /api/write"):
    return _write(note)


@app.get("/api/rows")
def rows(limit: int = 10):
    total, data = _rows(limit)
    return {"total": total, "rows": data}


@app.get("/", response_class=HTMLResponse)
def index():
    try:
        w = _write(f"page view {datetime.now(timezone.utc).isoformat(timespec='seconds')}")
        total, data = _rows(10)
        status = f"Lakebase OK. Wrote row {w['id']}. Table has {total} rows."
    except Exception as e:
        data, status = [], f"Lakebase ERROR: {str(e)[:300]}"
    body = "".join(
        f"<tr><td>{r['id']}</td><td>{r['source']}</td><td>{r['note']}</td><td>{r['created_at']}</td></tr>" for r in data
    )
    return f"""<html><head><title>xws-ba-app</title>
<style>body{{font-family:DM Sans,Arial,sans-serif;margin:32px;color:#0B2026}}
td,th{{border-bottom:1px solid #ddd;padding:6px 10px;text-align:left}} h1{{color:#FF3621}}</style></head>
<body><h1>xws-ba-app</h1><p>{status}</p><p>Served by {socket.gethostname()}</p>
<table><tr><th>id</th><th>source</th><th>note</th><th>created_at (UTC)</th></tr>{body}</table></body></html>"""


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")))
