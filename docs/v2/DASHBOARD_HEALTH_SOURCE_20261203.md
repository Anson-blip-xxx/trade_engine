# Dashboard health source isolation

The current execution route selects the account; an explicit deployment setting
selects the health producer. Neither the newest health row nor the management
heartbeat is evidence of runtime mode. The latter is shared by management-only
and typed deployments.

Apply `db/postgres_v2_health_dashboard.sql` with the isolated V2 schema as
`search_path`, as the existing view owner. This is an additive, repeatable
`CREATE OR REPLACE VIEW`: original `account_id,payload` columns remain first;
`state_id,health_key` are appended. Existing view SELECT grants remain; do not
grant the dashboard access to all business state or history. New installations
receive the same view from `db/postgres_v2_core_schema.sql`.

Before deploying the dashboard, independently inspect the actual controller's
`V2_CONTROLLER_WORKER_MODE`. If it is `TYPED_STRATEGY`, use this dashboard-only
systemd drop-in (no secrets):

```ini
[Service]
Environment=V2_CONTROLLER_WORKER_MODE=TYPED_STRATEGY
```

Use `LEGACY` only for a verified legacy deployment. Missing, unknown and
management-only values deliberately show unknown health. Apply the view first,
then the dashboard code/assets and explicit setting; reload systemd and restart
only `trade-v2-dashboard.service`. Changing this dashboard setting cannot change
the controller, execution route or trading permissions. Recheck it when changing
controller mode. The old reader is SQL-compatible but would read both health
keys from the expanded view; do not roll back only the dashboard artifact. A
legacy rollback must also restore the view's `scope->>'key'='latest'` predicate
(retain the appended columns to avoid dropping the view). This rollback is only
valid for a verified legacy controller. With a typed controller, retain the new
reader and set its mode to `UNKNOWN` if deployment evidence is uncertain; never
restore the old reader's legacy green/lag as typed health.

The health read uses one account-scoped StateKey UUID lookup through the view,
not history scans, timestamp ranking or table-wide aggregation. Typed mode only
reads `typed-latest`; legacy mode only reads `latest`. Scope, payload mode and
freshness (60 seconds, up to 5 seconds clock skew) are validated. Missing or stale
typed evidence never falls back to legacy lag or a legacy green status.

Current typed health payloads do not record a route-generation binding and do
not evaluate typed candidate queues. Even a fresh typed observation is therefore
displayed as partial business evidence, with aggregate execution health unknown.
Its real order/settlement/capital findings remain visible. This display fix does
not claim to cure queue throughput or change typed-lane alert semantics.

QA: `tests/v2_core/test_v2_dashboard_health_source.py` covers pure mode/scope/time
checks, browser unknown/partial rendering and isolated PostgreSQL source/account
selection, repeatable migration and primary-key query planning. Run the existing
dashboard/account-scope/trading-health suites too. PostgreSQL checks require the
explicit isolated QA database, never the running trading database.

2026-12-03 validation: 80 tests passed in 41.23 seconds, covering the new source
selection tests plus dashboard, account scope, resilience, business health,
typed health PostgreSQL, UI and cash-basis grants. Isolated diagnostics remain at
`/tmp/v2-data-qa.0UXYiv`; the temporary database was removed. No venue orders were
part of this test run.
