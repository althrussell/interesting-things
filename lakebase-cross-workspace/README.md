# Lakebase cross-workspace access

A tested answer to a common question: Lakebase and the Databricks Apps that write to it live in one workspace
(here called **BA**), and dev and prod workspaces on the same metastore need to read that data. A Lakebase
database registered as a Unity Catalog catalog in BA fails from the other workspaces with:

```
[FAILED_JDBC.CONNECTION] Failed JDBC jdbc:postgresql:*** on the operation: Failed to connect to the database. SQLSTATE: HV000
```

## Contents
- **`Lakebase_Cross_Workspace_Access_Guide.pdf`**: customer-ready guidance. Why the query fails, the recommended
  design, configuration steps, change data feed, direct Postgres with OAuth, restricting Lakebase ingress
  without affecting Apps, the validation results, a best-practice checklist and limitations.
- **`RUNBOOK.md`**: every command used to build and run the validation, parameterised.
- **`policies/`**: account network policy templates (cross-workspace allow rules, Lakebase public restriction,
  caller egress). The workspace IDs and the IP range are placeholders.
- **`app/`**: a minimal FastAPI Databricks App that writes to Lakebase, used to prove Apps are unaffected.
- **`scripts/`**: `sqltest.py` and `clitest.py` record each check as JSON evidence; `q3_direct_pg.py`,
  `dev_egress_check.py` and `q4_check.sh` are the direct-Postgres, egress and ingress checks.

## Key takeaways
- **The failure is a network check, not a grant.** If the workspace that owns Lakebase has IP access lists or
  private-only access, serverless compute in other workspaces is refused. Turning on an IP access list in BA
  reproduced the error within seconds.
- **Cross-workspace access (Beta) fixes it for named workspaces.** An allow rule on BA's network policy (source:
  the dev and prod workspace IDs, access type: Lakebase runtime) restored reads in about two minutes, with the IP
  access list still on. Removing prod from the rule blocked it again within a minute.
- **Two ways to feed dev and prod.** Option A keeps BA write-free: a scheduled job in prod copies from the
  registered catalog into prod tables (`MERGE` on an `updated_at` watermark). Option B, Lakebase change data feed,
  writes `lb_<table>_history` Delta tables into a landing catalog that only BA can write (through a dedicated
  service principal), with full change history and no query load on Lakebase.
- **Direct Postgres stays private and needs no password.** From serverless compute the Lakebase host resolves to
  a private address. Tokens must come from the owning workspace; a token request from prod returns `NotFound`.
  Prod also needs a BA rule for the `workspace_api` scope `postgres`, or the token request gets a 403.
- **Lakebase and Apps are separate ingress access types.** Restricting Lakebase on BA's public ingress refused
  psql from the internet while the App kept serving users and writing to Lakebase.

## Gotchas we hit
- Isolating a Lakebase catalog removed the owning workspace's own binding; add it back explicitly.
- Creating a change data feed that writes as a service principal needs the **Service Principal User** role on it.
- History tables are owned by the writer, so readers need `SELECT`; grant it on the schema, and from the
  workspace with the read-write binding (grants fail where the catalog is read-only).
- A service principal that requests Lakebase tokens needs the **workspace-access** entitlement in BA.
- `LAKEBASE_ENDPOINT` is not injected into Apps by the `postgres` resource; set it in `app.yaml`.
- A caller with restricted serverless egress and BA **not** listed as an allowed destination could still read
  Lakebase in our test (internet was blocked). The documentation requires both sides; configure both.
- In dry-run mode an allow rule is only recorded; it does not open access.

## Validation scope
Run on 9 December 2026 on AWS (one region, one metastore, three serverless workspaces, Lakebase Autoscaling on
Postgres 17). Cross-workspace access is Beta and Lakebase change data feed is Public Preview. The same features
are documented for Azure Databricks; see the references in the PDF.
