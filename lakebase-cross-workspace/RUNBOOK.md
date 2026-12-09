# Runbook: reproduce the validation

The commands we ran, in order, with every account-specific value replaced by a variable. Set these first:

```bash
ACCT=<account-profile>          # account-level CLI profile (account admin)
BA=<ba-profile>                 # workspace that owns Lakebase and the Apps
PROD=<prod-profile>             # consumer workspace, egress unrestricted
DEV=<dev-profile>               # consumer workspace, egress restricted
BA_ID=<ba-workspace-id>; PROD_ID=<prod-workspace-id>; DEV_ID=<dev-workspace-id>
PROD_WH=<prod-serverless-warehouse-id>; DEV_WH=<dev-serverless-warehouse-id>
```

All three workspaces must be on the same metastore and in the same region. An account admin must first turn on
**Cross Workspace Network Policy** on the account console **Previews** page.

## 1. BA: Lakebase project, App, UC catalog

```bash
databricks postgres create-project app-db --json '{"spec": {"display_name": "BA app database"}}' --profile $BA

databricks apps create --profile $BA --json '{"name":"ba-app","resources":[{"name":"postgres","postgres":{
  "branch":"projects/app-db/branches/production",
  "database":"projects/app-db/branches/production/databases/databricks-postgres",
  "permission":"CAN_CONNECT_AND_CREATE"}}]}'
databricks workspace import-dir app /Workspace/Users/<you>/ba-app --overwrite --profile $BA
databricks apps deploy ba-app --source-code-path /Workspace/Users/<you>/ba-app --profile $BA

databricks postgres create-catalog ba_lakebase --profile $BA \
  --json '{"spec":{"postgres_database":"databricks_postgres","branch":"projects/app-db/branches/production"}}'
databricks catalogs update ba_lakebase --isolation-mode ISOLATED --profile $BA
# Add BA's own binding explicitly: isolating the catalog does not keep it.
databricks workspace-bindings update-bindings catalog ba_lakebase --profile $BA --json "{\"add\":[
  {\"workspace_id\":$BA_ID,\"binding_type\":\"BINDING_TYPE_READ_WRITE\"},
  {\"workspace_id\":$PROD_ID,\"binding_type\":\"BINDING_TYPE_READ_ONLY\"},
  {\"workspace_id\":$DEV_ID,\"binding_type\":\"BINDING_TYPE_READ_ONLY\"}]}"
```

## 2. Baseline, then reproduce the failure

```bash
Q="SELECT count(*) FROM ba_lakebase.app.events"
python3 -I scripts/sqltest.py $PROD $PROD_WH T1-prod-baseline "$Q"           # expect SUCCEEDED

databricks ip-access-lists create --profile $BA \
  --json '{"label":"operator","list_type":"ALLOW","ip_addresses":["<your-range>/24"]}'
databricks workspace-conf set-status --json '{"enableIpAccessLists":"true"}' --profile $BA
python3 -I scripts/sqltest.py $PROD $PROD_WH T2-prod-after-ipacl "$Q"         # expect FAILED_JDBC.CONNECTION
```

## 3. Fix with the cross-workspace policy

Edit the workspace IDs in `policies/ba-policy.json`, then:

```bash
databricks account network-policies create-network-policy-rpc --json @policies/ba-policy.json --profile $ACCT
databricks account workspace-network-configuration update-workspace-network-option-rpc $BA_ID \
  --json "{\"workspace_id\":$BA_ID,\"network_policy_id\":\"ba-policy\"}" --profile $ACCT
python3 -I scripts/sqltest.py $PROD $PROD_WH T3-prod-after-policy "$Q"        # expect SUCCEEDED (we saw ~2 min)
```

## 4. Change data feed into a landing catalog

The landing catalog needs its own managed storage (an external location). Default storage is not supported, and
neither is storage reachable only through a private endpoint.

```bash
databricks catalogs create ba_landing --storage-root <s3-or-abfss-url>/landing --profile $PROD
databricks schemas create app_cdc ba_landing --profile $PROD
databricks catalogs update ba_landing --isolation-mode ISOLATED --profile $PROD
databricks workspace-bindings update-bindings catalog ba_landing --profile $PROD --json "{\"add\":[
  {\"workspace_id\":$BA_ID,\"binding_type\":\"BINDING_TYPE_READ_WRITE\"},
  {\"workspace_id\":$PROD_ID,\"binding_type\":\"BINDING_TYPE_READ_ONLY\"},
  {\"workspace_id\":$DEV_ID,\"binding_type\":\"BINDING_TYPE_READ_ONLY\"}]}"

# Writer service principal: USE CATALOG, USE SCHEMA, CREATE TABLE (grant from BA).
# You also need the Service Principal User role on it, or create-cdf-config is refused.
databricks postgres create-cdf-config projects/app-db/branches/production/databases/databricks-postgres \
  ba_landing app_cdc app --cdf-config-id app --service-principal <writer-sp-application-id> --profile $BA

# Readers: SELECT at schema level, granted from BA (grants fail where the catalog is read-only).
databricks grants update schema ba_landing.app_cdc --profile $BA \
  --json '{"changes":[{"principal":"<reader-group>","add":["USE_SCHEMA","SELECT"]}]}'
python3 -I scripts/sqltest.py $PROD $PROD_WH T5-prod-reads-feed "SELECT count(*) FROM ba_landing.app_cdc.lb_events_history"
```

## 5. Direct Postgres from prod with OAuth

```bash
# Reader SP: added to BA with the workspace-access entitlement, an OAuth Postgres role, SELECT on the table.
databricks postgres create-role projects/app-db/branches/production --role-id <reader-sp-app-id> --profile $BA \
  --json '{"spec": {"identity_type": "SERVICE_PRINCIPAL", "postgres_role": "<reader-sp-app-id>", "auth_method": "LAKEBASE_OAUTH_V1"}}'
databricks psql --project app-db --profile $BA -- -d databricks_postgres \
  -c 'GRANT USAGE ON SCHEMA app TO "<reader-sp-app-id>"; GRANT SELECT ON app.events TO "<reader-sp-app-id>";'
# Store reader-sp-client-id and reader-sp-secret in a prod secret scope, then run scripts/q3_direct_pg.py
# as a serverless job in prod with widgets ba_host, endpoint and secret_scope.
```

Without the `workspace_api` / `postgres` rule in `ba-policy.json`, the token request from prod returns
`403 Request does not meet the requirements of the workspace's ingress network policy`.

## 6. Restrict Lakebase on BA's public ingress, keep the Apps

```bash
databricks account network-policies update-network-policy-rpc ba-policy \
  --json @policies/ba-policy-restrict-lakebase-public.json --profile $ACCT
BA_PROFILE=$BA PROD_PROFILE=$PROD PROD_WAREHOUSE=$PROD_WH APP_URL=<app-url> \
  LAKEBASE_PROJECT=app-db LAKEBASE_TABLE=ba_lakebase.app.events scripts/q4_check.sh
# expect: psql "External authorization failed"; App HTTP 200; workspace API ok; prod read ok
```

## 7. Caller with restricted egress

```bash
databricks account network-policies create-network-policy-rpc --json @policies/caller-policy-restricted-egress.json --profile $ACCT
databricks account workspace-network-configuration update-workspace-network-option-rpc $DEV_ID \
  --json "{\"workspace_id\":$DEV_ID,\"network_policy_id\":\"dev-policy\"}" --profile $ACCT
python3 -I scripts/sqltest.py $DEV $DEV_WH T8-dev-read "$Q"
```

`scripts/dev_egress_check.py` (serverless job in dev) confirms the egress restriction is active by trying two
internet URLs, then reads the Lakebase catalog.

## Clean up

Detach the policies (set the workspaces back to `default-policy`), delete the policies, turn off the IP access
list, then delete the App, the CDF config, the catalogs, the Lakebase project, the service principals and the
landing storage.
