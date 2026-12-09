#!/bin/bash
# Q4 check: with BA's public Lakebase access restricted, is direct psql denied while the App,
# workspace API and cross-workspace reads keep working? Writes one evidence JSON per run.
set -u
cd "$(dirname "$0")"
T=$(date -u +%Y%m%dT%H%M%SZ)
# Required env: BA_PROFILE, PROD_PROFILE, PROD_WAREHOUSE, APP_URL, LAKEBASE_PROJECT, LAKEBASE_TABLE
U="$APP_URL"
tmo() { perl -e 'alarm shift; exec @ARGV' "$@"; }

PSQL=$(tmo 45 databricks psql --project "$LAKEBASE_PROJECT" --profile "$BA_PROFILE" -- -d databricks_postgres -c "SELECT count(*) FROM app.events" 2>&1 | tr '\n' ' ' | cut -c1-400)
TOK=$(tmo 30 databricks auth token --profile "$BA_PROFILE" -o json 2>/dev/null | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")
APPW=$(curl -s -m 30 -o /dev/stdout -w " http=%{http_code}" -X POST -H "Authorization: Bearer $TOK" "$U/api/write?note=q4-check-$T" | cut -c1-300)
APPH=$(curl -s -m 30 -w " http=%{http_code}" -H "Authorization: Bearer $TOK" "$U/api/health" | cut -c1-300)
API=$(tmo 30 databricks current-user me --profile "$BA_PROFILE" -o json 2>&1 | python3 -c "import json,sys; t=sys.stdin.read()
try: print('ok', json.loads(t)['userName'])
except Exception: print('error', t[:200])")
XWS=$(tmo 200 python3 -I sqltest.py "$PROD_PROFILE" "$PROD_WAREHOUSE" T6-q4-prod-xws-read "SELECT count(*) AS rows FROM $LAKEBASE_TABLE")

python3 -I - "$T" "$PSQL" "$APPW" "$APPH" "$API" "$XWS" <<'EOF'
import json, sys
t, psql, appw, apph, api, xws = sys.argv[1:7]
rec = {"label": "T6-q4-lakebase-public-restricted", "started_utc": t,
       "direct_psql_from_operator_ip": psql, "app_write": appw, "app_health": apph,
       "workspace_api_from_operator_ip": api, "prod_cross_workspace_uc_read": xws}
json.dump(rec, open(f"../evidence/{t}_T6-q4-lakebase-public-restricted.json", "w"), indent=2)
for k, v in rec.items(): print(f"{k}: {v}")
EOF
