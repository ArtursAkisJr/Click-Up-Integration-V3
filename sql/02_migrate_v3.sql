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

-- Marker for the incremental sync's webhook-event processing (taskDeleted etc.).
ALTER TABLE public.clickup_events ADD COLUMN IF NOT EXISTS processed_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_clickup_events_unprocessed
    ON public.clickup_events (created_at)
    WHERE processed_at IS NULL;
