-- One-time migration from the V3 layout (idempotent, safe to re-run).
-- Runs after 01_schema.sql and before 03_views.sql so dependent old views are
-- dropped via CASCADE before their columns disappear; 03 recreates all views.

-- time_entries can legitimately reference tasks/lists outside the synced
-- hierarchy; these FKs made whole sync batches fail.
ALTER TABLE clickup.time_entries DROP CONSTRAINT IF EXISTS fk_time_entries_task_id;
ALTER TABLE clickup.time_entries DROP CONSTRAINT IF EXISTS fk_time_entries_list_id;
ALTER TABLE clickup.time_entries DROP CONSTRAINT IF EXISTS fk_time_entries_space_id;

-- ~45 date_* columns that the ClickUp API never returns (always NULL).
ALTER TABLE clickup.tasks
    DROP COLUMN IF EXISTS date_started CASCADE,
    DROP COLUMN IF EXISTS date_last_activity CASCADE,
    DROP COLUMN IF EXISTS date_template CASCADE,
    DROP COLUMN IF EXISTS date_reminder CASCADE,
    DROP COLUMN IF EXISTS date_recurring CASCADE,
    DROP COLUMN IF EXISTS date_closed_by CASCADE,
    DROP COLUMN IF EXISTS date_created_by CASCADE,
    DROP COLUMN IF EXISTS date_updated_by CASCADE,
    DROP COLUMN IF EXISTS date_archived CASCADE,
    DROP COLUMN IF EXISTS date_deleted CASCADE,
    DROP COLUMN IF EXISTS date_restored CASCADE,
    DROP COLUMN IF EXISTS date_trashed CASCADE,
    DROP COLUMN IF EXISTS date_moved CASCADE,
    DROP COLUMN IF EXISTS date_duplicated CASCADE,
    DROP COLUMN IF EXISTS date_merged CASCADE,
    DROP COLUMN IF EXISTS date_split CASCADE,
    DROP COLUMN IF EXISTS date_linked CASCADE,
    DROP COLUMN IF EXISTS date_unlinked CASCADE,
    DROP COLUMN IF EXISTS date_parent_changed CASCADE,
    DROP COLUMN IF EXISTS date_subtask_changed CASCADE,
    DROP COLUMN IF EXISTS date_priority_changed CASCADE,
    DROP COLUMN IF EXISTS date_status_changed CASCADE,
    DROP COLUMN IF EXISTS date_assignee_changed CASCADE,
    DROP COLUMN IF EXISTS date_due_changed CASCADE,
    DROP COLUMN IF EXISTS date_start_changed CASCADE,
    DROP COLUMN IF EXISTS date_time_estimate_changed CASCADE,
    DROP COLUMN IF EXISTS date_time_spent_changed CASCADE,
    DROP COLUMN IF EXISTS date_points_changed CASCADE,
    DROP COLUMN IF EXISTS date_tags_changed CASCADE,
    DROP COLUMN IF EXISTS date_custom_fields_changed CASCADE,
    DROP COLUMN IF EXISTS date_watchers_changed CASCADE,
    DROP COLUMN IF EXISTS date_comments_changed CASCADE,
    DROP COLUMN IF EXISTS date_checklists_changed CASCADE,
    DROP COLUMN IF EXISTS date_attachments_changed CASCADE,
    DROP COLUMN IF EXISTS date_dependencies_changed CASCADE,
    DROP COLUMN IF EXISTS date_linked_tasks_changed CASCADE,
    DROP COLUMN IF EXISTS date_subtasks_changed CASCADE,
    DROP COLUMN IF EXISTS date_recurring_changed CASCADE,
    DROP COLUMN IF EXISTS date_template_changed CASCADE,
    DROP COLUMN IF EXISTS date_permission_level_changed CASCADE,
    DROP COLUMN IF EXISTS date_list_type_changed CASCADE,
    DROP COLUMN IF EXISTS date_icon_changed CASCADE,
    DROP COLUMN IF EXISTS date_public_changed CASCADE,
    DROP COLUMN IF EXISTS date_drop_down_changed CASCADE;

-- Empty placeholder replaced by the clickup_fact_wip view.
DROP TABLE IF EXISTS public.clickup_dim_wip;

-- clickup.employees was one row per person (PRIMARY KEY (user_id)), which could
-- not represent a change in contracted hours. Move to one row per employment
-- period; 01_schema.sql only creates the new shape on a fresh database, so an
-- existing table is converted here, before 03_views.sql reads it.
ALTER TABLE clickup.employees ADD COLUMN IF NOT EXISTS id BIGSERIAL;
ALTER TABLE clickup.employees DROP CONSTRAINT IF EXISTS employees_pkey;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'clickup.employees'::regclass AND contype = 'p'
    ) THEN
        ALTER TABLE clickup.employees ADD PRIMARY KEY (id);
    END IF;
END $$;
ALTER TABLE clickup.employees ALTER COLUMN user_id SET NOT NULL;

-- Flags overlapping periods, which would double a person's capacity. Empty is
-- the healthy state; the seed script fails if this returns anything.
CREATE OR REPLACE VIEW public.clickup_check_employee_periods AS
SELECT a.user_id,
       a.id AS period_a, a.start_date AS a_start, a.end_date AS a_end,
       b.id AS period_b, b.start_date AS b_start, b.end_date AS b_end
FROM clickup.employees a
JOIN clickup.employees b
  ON a.user_id = b.user_id
 AND a.id < b.id
 AND DATERANGE(a.start_date, a.end_date, '[]') && DATERANGE(b.start_date, b.end_date, '[]');

-- Marker for the incremental sync's webhook-event processing (taskDeleted etc.).
ALTER TABLE public.clickup_events ADD COLUMN IF NOT EXISTS processed_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_clickup_events_unprocessed
    ON public.clickup_events (created_at)
    WHERE processed_at IS NULL;
