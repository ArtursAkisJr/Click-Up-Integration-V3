-- PowerBI reporting views (public schema, clickup_ prefix).
-- Single source of truth: applied by supabase_upload/supabase_setup.py, which
-- substitutes {{PROJECT_LIST_ID}}, {{CLIENTS_LIST_ID}}, {{TZ}} and
-- {{ABSENCE_TASK_IDS}}.
--
-- Views are dropped first because several change column sets between versions
-- (CREATE OR REPLACE cannot alter a view's columns).

DROP VIEW IF EXISTS public.clickup_fact_utilization CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_wip_monthly CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_wip CASCADE;
DROP VIEW IF EXISTS public.clickup_map_task_project CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_estimatevsactual CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_standardhoursmonthly CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_standardhours CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_nonchargeablecheck CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_billableonnonchargeablecheck CASCADE;
DROP VIEW IF EXISTS public.clickup_fact_timesheet CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_projects CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_tasks CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_clients CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_lists CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_spaces CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_folders CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_members CASCADE;
DROP VIEW IF EXISTS public.clickup_dim_calendar CASCADE;

-- ── Dimensions ───────────────────────────────────────────────────────────────

CREATE VIEW public.clickup_dim_tasks AS
SELECT
    t.id AS task_id,
    t.name AS task_name,
    t.status,
    t.orderindex,
    t.priority,
    t.due_date,
    t.start_date,
    t.date_created,
    t.date_updated,
    t.date_closed,
    t.closed,
    t.archived,
    t.list_id,
    t.folder_id,
    t.space_id,
    t.custom_id,
    t.parent,
    t.team_id,
    t.points,
    t.time_estimate,
    t.time_spent,
    t.duration_hours,
    t.time_estimate / 3600000.0 AS estimate_hours,
    (
        SELECT cf->'value'->0->>'id'
        FROM jsonb_array_elements(t.custom_fields) cf
        WHERE cf->>'name' = 'Account Name'
        LIMIT 1
    ) AS client_id,
    (
        SELECT cf->'value'->0->>'name'
        FROM jsonb_array_elements(t.custom_fields) cf
        WHERE cf->>'name' = 'Account Name'
        LIMIT 1
    ) AS client_name
FROM clickup.tasks t;

CREATE VIEW public.clickup_dim_clients AS
SELECT *
FROM clickup.tasks t
WHERE t.list_id = '{{CLIENTS_LIST_ID}}';

CREATE VIEW public.clickup_dim_lists AS
SELECT * FROM clickup.lists;

CREATE VIEW public.clickup_dim_spaces AS
SELECT * FROM clickup.spaces;

CREATE VIEW public.clickup_dim_folders AS
SELECT * FROM clickup.folders;

CREATE VIEW public.clickup_dim_members AS
SELECT * FROM clickup.team_members;

-- Projects: one task per project, with client and budget custom fields.
-- Net Fee is a ClickUp formula field (Gross Fee - Subcontractor Expenses), so
-- it is recomputed here rather than read from the JSON.
CREATE VIEW public.clickup_dim_projects AS
WITH base AS (
    SELECT
        t.*,
        (
            SELECT cf->'value'->0->>'id'
            FROM jsonb_array_elements(t.custom_fields) cf
            WHERE cf->>'name' = 'Account Name'
            LIMIT 1
        ) AS client_id,
        (
            SELECT cf->'value'->0->>'name'
            FROM jsonb_array_elements(t.custom_fields) cf
            WHERE cf->>'name' = 'Account Name'
            LIMIT 1
        ) AS client_name,
        (
            SELECT NULLIF(cf->>'value', '')::numeric
            FROM jsonb_array_elements(t.custom_fields) cf
            WHERE cf->>'name' = 'Gross Fee'
            LIMIT 1
        ) AS gross_fee,
        (
            SELECT NULLIF(cf->>'value', '')::numeric
            FROM jsonb_array_elements(t.custom_fields) cf
            WHERE cf->>'name' = 'Subcontractor Expenses'
            LIMIT 1
        ) AS subcontractor_expenses,
        (
            SELECT NULLIF(cf->>'value', '')::numeric
            FROM jsonb_array_elements(t.custom_fields) cf
            WHERE cf->>'name' = 'Hourly Rate'
            LIMIT 1
        ) AS hourly_rate
    FROM clickup.tasks t
    -- parent IS NULL: subtasks of project tasks live in the same list and
    -- must not appear as projects themselves
    WHERE t.list_id = '{{PROJECT_LIST_ID}}' AND t.parent IS NULL
)
SELECT
    b.*,
    CASE
        WHEN b.gross_fee IS NULL AND b.subcontractor_expenses IS NULL THEN NULL
        ELSE COALESCE(b.gross_fee, 0) - COALESCE(b.subcontractor_expenses, 0)
    END AS net_fee,
    CASE
        WHEN b.hourly_rate IS NULL OR b.hourly_rate = 0 THEN NULL
        ELSE (COALESCE(b.gross_fee, 0) - COALESCE(b.subcontractor_expenses, 0)) / b.hourly_rate
    END AS budget_hours
FROM base b;

-- Calendar: range extends automatically one full year past the current year.
CREATE VIEW public.clickup_dim_calendar AS
SELECT
    d::date AS date_id,
    d::date AS date,
    EXTRACT(YEAR FROM d) AS year,
    EXTRACT(MONTH FROM d) AS month,
    TO_CHAR(d, 'Mon') AS month_short,
    TO_CHAR(d, 'Month') AS month_long,
    EXTRACT(DAY FROM d) AS day,
    EXTRACT(DOY FROM d) AS day_of_year,
    EXTRACT(DOW FROM d) AS day_of_week,
    TO_CHAR(d, 'Dy') AS day_short,
    TO_CHAR(d, 'Day') AS day_name,
    EXTRACT(WEEK FROM d) AS week_of_year,
    'Q' || EXTRACT(QUARTER FROM d) || '-' || EXTRACT(YEAR FROM d) AS quarter,
    CASE WHEN EXTRACT(MONTH FROM d) >= 7 THEN EXTRACT(YEAR FROM d) + 1 ELSE EXTRACT(YEAR FROM d) END AS fiscal_year,
    'FQ' ||
      CASE
        WHEN EXTRACT(MONTH FROM d) BETWEEN 7 AND 9 THEN 1
        WHEN EXTRACT(MONTH FROM d) BETWEEN 10 AND 12 THEN 2
        WHEN EXTRACT(MONTH FROM d) BETWEEN 1 AND 3 THEN 3
        ELSE 4
      END || '-' ||
      (CASE WHEN EXTRACT(MONTH FROM d) >= 7 THEN EXTRACT(YEAR FROM d) + 1 ELSE EXTRACT(YEAR FROM d) END) AS fiscal_quarter,
    (EXTRACT(DOW FROM d) IN (0, 6)) AS is_weekend,
    nh.name AS holiday_name,
    CASE WHEN nh.date IS NOT NULL OR EXTRACT(DOW FROM d) IN (0, 6) THEN 0 ELSE 8 END AS standard_hours,
    CASE WHEN nh.date IS NOT NULL OR EXTRACT(DOW FROM d) IN (0, 6) THEN 0 ELSE 8 END AS working_hours
FROM generate_series(
    '2025-01-01'::date,
    (DATE_TRUNC('year', CURRENT_DATE) + INTERVAL '2 years' - INTERVAL '1 day')::date,
    INTERVAL '1 day'
) d
LEFT JOIN clickup.national_holidays nh ON d::date = nh.date;

-- ── Facts ────────────────────────────────────────────────────────────────────

-- Timesheet: excludes running timers (ClickUp reports them with negative
-- duration) and adds local-time columns so hours land on the right workday.
CREATE VIEW public.clickup_fact_timesheet AS
SELECT
    te.*,
    (te.start_datetime AT TIME ZONE 'UTC' AT TIME ZONE '{{TZ}}') AS local_start,
    (te.end_datetime AT TIME ZONE 'UTC' AT TIME ZONE '{{TZ}}') AS local_end,
    (te.start_datetime AT TIME ZONE 'UTC' AT TIME ZONE '{{TZ}}')::date AS local_date
FROM clickup.time_entries te
WHERE te.duration IS NULL OR te.duration >= 0;

-- Standard hours per user per day.
-- Join date comes from clickup.employees when present, otherwise the user's
-- first time entry. A partial first month simply contributes 8 h per working
-- day from the join date (the old view inflated every join month to ~174 h).
-- weekly_hours pro-rates part-time employees (40 = full time).
--
-- clickup.employees holds one row per employment period, so the join below
-- yields one member row per period and a person who changed contracted hours is
-- costed at the rate in force on each date. Periods must not overlap or a date
-- matches twice and capacity doubles; public.clickup_check_employee_periods
-- reports any overlap.
--
-- Absence (vacation, sick leave/PTO, national holiday — see ABSENCE_TASK_IDS in
-- common/config.py) is deducted from capacity rather than counted against
-- utilization: a week off removes ~40 h of available hours instead of adding
-- 40 h of unbilled time. Internal work such as admin or business development is
-- deliberately NOT deducted, since the person was at work and not earning.
CREATE VIEW public.clickup_fact_standardhours AS
WITH members AS (
    SELECT
        tm.id AS user_id,
        COALESCE(e.start_date, fe.first_entry_date) AS join_date,
        e.end_date,
        COALESCE(e.weekly_hours, 40) AS weekly_hours
    FROM clickup.team_members tm
    LEFT JOIN clickup.employees e ON e.user_id = tm.id
    LEFT JOIN (
        SELECT
            user_id,
            MIN((start_datetime AT TIME ZONE 'UTC' AT TIME ZONE '{{TZ}}')::date) AS first_entry_date
        FROM clickup.time_entries
        WHERE user_id IS NOT NULL AND start_datetime IS NOT NULL
        GROUP BY user_id
    ) fe ON fe.user_id = tm.id
    WHERE COALESCE(e.start_date, fe.first_entry_date) IS NOT NULL
),
absence AS (
    SELECT
        user_id,
        local_date,
        SUM(duration_hours) AS absence_hours_logged
    FROM public.clickup_fact_timesheet
    WHERE user_id IS NOT NULL
      AND local_date IS NOT NULL
      AND task_id IN ({{ABSENCE_TASK_IDS}})
    GROUP BY user_id, local_date
),
daily AS (
    SELECT
        c.date_id,
        c.date,
        c.year,
        c.month,
        c.day,
        c.is_weekend,
        c.holiday_name,
        m.user_id,
        m.join_date,
        c.standard_hours * (m.weekly_hours / 40.0) AS gross_standard_hours,
        COALESCE(a.absence_hours_logged, 0) AS absence_hours_logged
    FROM public.clickup_dim_calendar c
    JOIN members m
      ON c.date >= m.join_date
     AND (m.end_date IS NULL OR c.date <= m.end_date)
    LEFT JOIN absence a
      ON a.user_id = m.user_id AND a.local_date = c.date
),
-- The deduction is capped at the day's own capacity, which keeps two cases
-- honest: a 12 h vacation entry on an 8 h day removes 8 h (never more, and
-- never leaking into another day), and absence logged on a weekend or national
-- holiday removes nothing because that day already carries 0 h. Without the cap
-- the ~394 h logged against National Holiday would be deducted from days the
-- calendar had already zeroed out, pushing capacity negative.
daily_net AS (
    SELECT
        d.*,
        LEAST(d.absence_hours_logged, d.gross_standard_hours) AS absence_hours,
        d.gross_standard_hours
            - LEAST(d.absence_hours_logged, d.gross_standard_hours) AS standard_hours
    FROM daily d
),
monthly AS (
    SELECT
        user_id,
        year,
        month,
        COUNT(*) FILTER (WHERE gross_standard_hours > 0) AS working_days_in_month,
        COUNT(*) FILTER (WHERE standard_hours > 0) AS available_days_in_month,
        SUM(gross_standard_hours) AS total_standard_hours_in_month,
        SUM(absence_hours) AS total_absence_hours_in_month
    FROM daily_net
    GROUP BY user_id, year, month
)
SELECT
    d.date_id,
    d.date,
    d.user_id,
    d.join_date,
    d.gross_standard_hours,
    d.absence_hours,
    d.standard_hours AS adjusted_standard_hours,
    d.standard_hours AS final_standard_hours,
    mo.working_days_in_month,
    mo.available_days_in_month,
    mo.total_standard_hours_in_month,
    mo.total_absence_hours_in_month,
    d.year,
    d.month,
    d.day,
    d.is_weekend,
    d.holiday_name,
    'Active' AS user_status
FROM daily_net d
LEFT JOIN monthly mo
    ON d.user_id = mo.user_id AND d.year = mo.year AND d.month = mo.month;

-- total_standard_hours_in_month is gross calendar capacity (unchanged meaning for
-- existing PowerBI measures); total_final_standard_hours is capacity net of
-- absence and is what utilization divides by.
CREATE VIEW public.clickup_fact_standardhoursmonthly AS
SELECT
    user_id,
    year,
    month,
    MAX(working_days_in_month) AS working_days_in_month,
    MAX(available_days_in_month) AS available_days_in_month,
    MAX(total_standard_hours_in_month) AS total_standard_hours_in_month,
    MAX(total_absence_hours_in_month) AS total_absence_hours_in_month,
    SUM(final_standard_hours) AS total_final_standard_hours,
    MIN(join_date) AS join_date,
    (DATE_TRUNC('month', MIN(join_date)) =
     DATE_TRUNC('month', MAKE_DATE(year::int, month::int, 1))) AS is_join_month,
    MAX(user_status) AS status
FROM public.clickup_fact_standardhours
GROUP BY user_id, year, month;

-- Utilization per user per month: logged and billable hours vs available hours.
--
-- standard_hours is net of absence, and absence hours are kept out of the
-- numerator as well. Both sides matter: deducting absence from capacity while
-- still counting the 8 h someone logs against "National Holiday" as work would
-- overstate utilization exactly as much as the old view understated it.
CREATE VIEW public.clickup_fact_utilization AS
WITH logged AS (
    SELECT
        user_id,
        EXTRACT(YEAR FROM local_date)::int AS year,
        EXTRACT(MONTH FROM local_date)::int AS month,
        -- `task_id NOT IN (...)` is NULL for entries with no task, which FILTER
        -- would drop, so untasked hours are re-admitted explicitly.
        SUM(duration_hours) FILTER (
            WHERE task_id IS NULL OR task_id NOT IN ({{ABSENCE_TASK_IDS}})
        ) AS hours_logged,
        SUM(duration_hours) FILTER (
            WHERE billable AND (task_id IS NULL OR task_id NOT IN ({{ABSENCE_TASK_IDS}}))
        ) AS billable_hours,
        SUM(duration_hours) FILTER (
            WHERE task_id IN ({{ABSENCE_TASK_IDS}})
        ) AS absence_hours_logged
    FROM public.clickup_fact_timesheet
    WHERE user_id IS NOT NULL AND local_date IS NOT NULL
    GROUP BY 1, 2, 3
),
standard AS (
    SELECT
        user_id,
        year::int AS year,
        month::int AS month,
        SUM(final_standard_hours) AS standard_hours,
        SUM(gross_standard_hours) AS gross_standard_hours,
        SUM(absence_hours) AS absence_hours
    FROM public.clickup_fact_standardhours
    GROUP BY 1, 2, 3
)
SELECT
    s.user_id,
    tm.username,
    tm.email,
    s.year,
    s.month,
    MAKE_DATE(s.year, s.month, 1) AS month_start,
    s.standard_hours,
    s.gross_standard_hours,
    s.absence_hours,
    COALESCE(l.absence_hours_logged, 0) AS absence_hours_logged,
    COALESCE(l.hours_logged, 0) AS hours_logged,
    COALESCE(l.billable_hours, 0) AS billable_hours,
    COALESCE(l.hours_logged, 0) - COALESCE(l.billable_hours, 0) AS nonbillable_hours,
    ROUND((100.0 * COALESCE(l.hours_logged, 0) / NULLIF(s.standard_hours, 0))::numeric, 1) AS utilization_pct,
    ROUND((100.0 * COALESCE(l.billable_hours, 0) / NULLIF(s.standard_hours, 0))::numeric, 1) AS billable_utilization_pct,
    -- Utilization against gross calendar capacity, i.e. the pre-fix number.
    -- Kept so a month can be compared both ways and the change audited.
    ROUND((100.0 * COALESCE(l.billable_hours, 0) / NULLIF(s.gross_standard_hours, 0))::numeric, 1) AS billable_utilization_gross_pct
FROM standard s
LEFT JOIN logged l ON l.user_id = s.user_id AND l.year = s.year AND l.month = s.month
LEFT JOIN clickup.team_members tm ON tm.id = s.user_id;

-- Maps every task under a project task (any subtask depth) to that project.
-- Time is logged directly on project tasks or their subtasks in the projects
-- list, so the project is the top-level ancestor task in that list.
CREATE VIEW public.clickup_map_task_project AS
WITH RECURSIVE task_project AS (
    SELECT t.id AS task_id, t.id AS project_id
    FROM clickup.tasks t
    WHERE t.list_id = '{{PROJECT_LIST_ID}}' AND t.parent IS NULL
    UNION ALL
    SELECT t.id, tp.project_id
    FROM clickup.tasks t
    JOIN task_project tp ON t.parent = tp.task_id
)
SELECT task_id, project_id FROM task_project;

-- WIP vs budget per project. work_value_eur is logged hours priced at the
-- project's hourly rate; budget is Net Fee.
CREATE VIEW public.clickup_fact_wip AS
WITH entries AS (
    SELECT
        m.project_id,
        te.duration_hours,
        te.billable,
        te.local_date
    FROM public.clickup_fact_timesheet te
    JOIN public.clickup_map_task_project m ON te.task_id = m.task_id
)
SELECT
    p.id AS project_id,
    p.name AS project_name,
    p.client_id,
    p.client_name,
    p.status,
    p.gross_fee,
    p.subcontractor_expenses,
    p.net_fee,
    p.hourly_rate,
    p.budget_hours,
    COALESCE(SUM(e.duration_hours), 0) AS hours_logged,
    COALESCE(SUM(e.duration_hours) FILTER (WHERE e.billable), 0) AS billable_hours,
    COALESCE(SUM(e.duration_hours) FILTER (WHERE NOT COALESCE(e.billable, FALSE)), 0) AS nonbillable_hours,
    -- NULL (not 0) when the project has no Hourly Rate in ClickUp, so missing
    -- rates show as blank rather than a fake 0 % consumption
    ROUND((COALESCE(SUM(e.duration_hours), 0) * p.hourly_rate)::numeric, 2) AS work_value_eur,
    p.net_fee - ROUND((COALESCE(SUM(e.duration_hours), 0) * p.hourly_rate)::numeric, 2) AS budget_remaining_eur,
    p.budget_hours - COALESCE(SUM(e.duration_hours), 0) AS hours_remaining,
    ROUND((100.0 * COALESCE(SUM(e.duration_hours), 0) * p.hourly_rate
        / NULLIF(p.net_fee, 0))::numeric, 1) AS budget_consumed_pct,
    MIN(e.local_date) AS first_entry_date,
    MAX(e.local_date) AS last_entry_date
FROM public.clickup_dim_projects p
LEFT JOIN entries e ON e.project_id = p.id
GROUP BY
    p.id, p.name, p.client_id, p.client_name, p.status,
    p.gross_fee, p.subcontractor_expenses, p.net_fee, p.hourly_rate, p.budget_hours;

-- Monthly burn per project, for budget burn-down charts.
CREATE VIEW public.clickup_fact_wip_monthly AS
SELECT
    p.id AS project_id,
    p.name AS project_name,
    p.client_name,
    EXTRACT(YEAR FROM te.local_date)::int AS year,
    EXTRACT(MONTH FROM te.local_date)::int AS month,
    MAKE_DATE(EXTRACT(YEAR FROM te.local_date)::int, EXTRACT(MONTH FROM te.local_date)::int, 1) AS month_start,
    SUM(te.duration_hours) AS hours_logged,
    SUM(te.duration_hours) FILTER (WHERE te.billable) AS billable_hours,
    ROUND((SUM(te.duration_hours) * p.hourly_rate)::numeric, 2) AS work_value_eur
FROM public.clickup_dim_projects p
JOIN public.clickup_map_task_project m ON m.project_id = p.id
JOIN public.clickup_fact_timesheet te ON te.task_id = m.task_id
WHERE te.local_date IS NOT NULL
GROUP BY p.id, p.name, p.client_name, p.hourly_rate, 4, 5, 6;

-- Estimate vs actual per task (only tasks that have an estimate).
CREATE VIEW public.clickup_fact_estimatevsactual AS
WITH actuals AS (
    SELECT task_id, SUM(duration_hours) AS tracked_hours
    FROM public.clickup_fact_timesheet
    WHERE task_id IS NOT NULL
    GROUP BY task_id
)
SELECT
    t.id AS task_id,
    t.name AS task_name,
    t.status,
    t.closed,
    t.list_id,
    t.list_name,
    t.folder_id,
    t.time_estimate / 3600000.0 AS estimate_hours,
    COALESCE(a.tracked_hours, 0) AS actual_hours,
    COALESCE(a.tracked_hours, 0) - t.time_estimate / 3600000.0 AS variance_hours,
    ROUND((100.0 * COALESCE(a.tracked_hours, 0) / NULLIF(t.time_estimate / 3600000.0, 0))::numeric, 1) AS pct_of_estimate
FROM clickup.tasks t
LEFT JOIN actuals a ON a.task_id = t.id
WHERE t.time_estimate IS NOT NULL AND t.time_estimate > 0;

-- Data-quality checks (unchanged logic, parameterised list id)
CREATE VIEW public.clickup_fact_nonchargeablecheck AS
SELECT
    te.timesheet_id,
    te.user_id,
    m.username,
    m.email,
    te.task_id,
    t.name AS task_name,
    t.status,
    t.list_id,
    t.space_id,
    te.start_datetime,
    te.end_datetime,
    te.duration_hours,
    te.billable
FROM clickup.time_entries te
JOIN clickup.tasks t ON te.task_id = t.id
LEFT JOIN clickup.team_members m ON te.user_id = m.id
WHERE t.list_id = '{{PROJECT_LIST_ID}}'
  AND te.billable = FALSE;

CREATE VIEW public.clickup_fact_billableonnonchargeablecheck AS
SELECT
    te.timesheet_id,
    te.user_id,
    m.username,
    m.email,
    te.task_id,
    t.name AS task_name,
    t.status,
    t.list_id,
    t.space_id,
    te.start_datetime,
    te.end_datetime,
    te.duration_hours,
    te.billable
FROM clickup.time_entries te
JOIN clickup.tasks t ON te.task_id = t.id
LEFT JOIN clickup.team_members m ON te.user_id = m.id
WHERE t.list_id <> '{{PROJECT_LIST_ID}}'
  AND te.billable = TRUE;
