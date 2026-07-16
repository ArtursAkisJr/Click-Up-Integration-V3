# ClickUp Backend (Futurcene)

Syncs ClickUp data into Supabase (Postgres) and exposes PowerBI reporting views:
timesheets, utilization, WIP vs budget, estimate vs actual.

## Architecture

```
ClickUp API ──(nightly full + hourly incremental sync, GitHub Actions)──▶ clickup.* tables
ClickUp webhooks ──▶ Edge Function clickup-webhook ──▶ public.clickup_events (raw event log)
                                                          │
                                  incremental sync applies taskDeleted events
clickup.* tables ──▶ public.clickup_* views ──▶ PowerBI
```

- `common/` — shared DB connection, config, and the single ClickUp API client
- `sync_scripts/` — orchestration (`sync_all.py` nightly, `sync_incremental.py` hourly)
- `supabase_upload/` — table uploaders (upsert via `ON CONFLICT`) and `supabase_setup.py`
- `sql/` — **single source of truth** for schema and views, applied idempotently:
  - `01_schema.sql` — tables, FKs, indexes, RLS (never drops anything)
  - `02_migrate_v3.sql` — one-time V3 migration (idempotent)
  - `03_views.sql` — all reporting views
- `supabase/functions/clickup-webhook/` — Edge Function capturing webhook events

## Setup

```bash
pip install -r requirements.txt
cp env_template.env env_real.env   # fill in credentials
python supabase_upload/supabase_setup.py   # apply schema + views (idempotent)
python sync_scripts/sync_all.py            # initial full sync
```

Deploy the webhook receiver (once):

```bash
supabase functions deploy clickup-webhook --no-verify-jwt
```

and register the function URL as a webhook in ClickUp (workspace level).

## Sync jobs (GitHub Actions)

- **Nightly Full Sync** (`daily-sync.yml`, 2:00 UTC): applies `sql/`, syncs
  spaces/members/folders/lists/tasks, time entries from Jan 1 of the *previous*
  year (history survives year boundaries), reconciles deletions.
- **Hourly Incremental Sync** (`hourly-incremental-sync.yml`, weekdays): applies
  webhook `taskDeleted` events, re-syncs tasks and a rolling
  `INCREMENTAL_WINDOW_DAYS` window of time entries.

Nothing ever drops the schema; all writes are upserts.

## Reporting views (public schema)

| View | Purpose |
|------|---------|
| `clickup_dim_tasks` / `_clients` / `_lists` / `_spaces` / `_folders` / `_members` | Dimensions |
| `clickup_dim_projects` | Project tasks + client + **Gross Fee, Subcontractor Expenses, Net Fee, Hourly Rate, budget hours** from custom fields |
| `clickup_dim_calendar` | Date dimension (extends one year ahead automatically, Latvian holidays) |
| `clickup_map_task_project` | Maps every (sub)task to its top-level project task |
| `clickup_fact_timesheet` | Time entries, excl. running timers, with Europe/Riga local dates |
| `clickup_fact_standardhours` (+`monthly`) | Standard hours per user/day; join date from `clickup.employees` or first time entry |
| `clickup_fact_utilization` | Monthly per-user logged/billable hours vs standard hours, utilization % |
| `clickup_fact_wip` | Per project: hours logged, work value €, budget remaining, % consumed |
| `clickup_fact_wip_monthly` | Monthly burn per project (burn-down charts) |
| `clickup_fact_estimatevsactual` | Task-level estimate vs tracked hours |
| `clickup_fact_nonchargeablecheck` / `_billableonnonchargeablecheck` | Data-quality checks |

### Utilization inputs

`clickup.employees` (optional, per user): `start_date`, `end_date`,
`weekly_hours` (default 40). Without a row, the join date falls back to the
user's first time entry and full-time hours are assumed.

**WIP vs budget requires the ClickUp custom fields** `Gross Fee`,
`Subcontractor Expenses` and `Hourly Rate` to be filled on project tasks in the
projects list — budget % stays blank for projects where they're missing.

## Testing connections

```bash
python test_connection/test_supabase_db.py
python test_connection/test_clickup_api.py
```
