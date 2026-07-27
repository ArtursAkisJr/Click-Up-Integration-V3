-- Idempotent schema for the ClickUp -> Supabase pipeline.
-- Safe to run on every deploy: never drops the schema or any data.
-- Applied by supabase_upload/supabase_setup.py (which substitutes {{...}} placeholders).

CREATE SCHEMA IF NOT EXISTS clickup;

CREATE TABLE IF NOT EXISTS clickup.sync_status (
    id SERIAL PRIMARY KEY,
    table_name TEXT,
    last_sync_time TIMESTAMP,
    sync_status TEXT,
    records_processed INT,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS clickup.spaces (
    id BIGINT PRIMARY KEY,
    name TEXT,
    private BOOLEAN,
    status TEXT,
    color TEXT,
    avatar TEXT,
    archived BOOLEAN,
    sync_status_id INTEGER,
    sync_status_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS clickup.team_members (
    id BIGINT PRIMARY KEY,
    username TEXT,
    email TEXT,
    color TEXT,
    profile_picture TEXT,
    initials TEXT,
    role TEXT,
    sync_status_id INTEGER,
    sync_status_timestamp TIMESTAMP
);

-- HR overrides used by the utilization views. Rows are optional: when a user
-- has no row here, views fall back to their first time entry as the join date
-- and assume full-time (40 h/week).
--
-- One row per employment PERIOD, not per person, so a change in contracted
-- hours is a new row rather than an edit that rewrites history: someone who
-- moves from part-time to full-time gets a closed period at the old rate and an
-- open one at the new rate. Periods for one user must not overlap, or the
-- calendar join in clickup_fact_standardhours matches a date twice and doubles
-- that person's capacity -- see clickup_check_employee_periods.
CREATE TABLE IF NOT EXISTS clickup.employees (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    start_date DATE,
    end_date DATE,
    weekly_hours NUMERIC DEFAULT 40,
    notes TEXT
);

-- start_date NULL means "fall back to the user's first time entry", which is
-- only meaningful once per user; explicit periods are unique by start date.
CREATE UNIQUE INDEX IF NOT EXISTS uq_employees_user_start
    ON clickup.employees (user_id, start_date) WHERE start_date IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_employees_user_open_start
    ON clickup.employees (user_id) WHERE start_date IS NULL;
CREATE INDEX IF NOT EXISTS idx_employees_user_id ON clickup.employees (user_id);
ALTER TABLE clickup.employees
    DROP CONSTRAINT IF EXISTS employees_period_valid;
ALTER TABLE clickup.employees
    ADD CONSTRAINT employees_period_valid
    CHECK (end_date IS NULL OR start_date IS NULL OR end_date >= start_date);

CREATE TABLE IF NOT EXISTS clickup.folders (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    orderindex INTEGER NOT NULL,
    override_statuses BOOLEAN NOT NULL,
    hidden BOOLEAN NOT NULL,
    space_id BIGINT NOT NULL,
    space_name TEXT,
    task_count INTEGER,
    lists TEXT[] NOT NULL,
    sync_status_id INTEGER,
    sync_status_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS clickup.lists (
    id TEXT PRIMARY KEY,
    name TEXT,
    orderindex INTEGER,
    content TEXT,
    status JSONB,
    priority JSONB,
    assignee JSONB,
    task_count INTEGER,
    due_date TEXT,
    start_date TEXT,
    folder_id TEXT,
    space_id BIGINT,
    space_name TEXT,
    archived BOOLEAN,
    override_statuses BOOLEAN,
    permission_level TEXT,
    statuses JSONB,
    template_id TEXT,
    public BOOLEAN,
    drop_down TEXT,
    created_at TEXT,
    updated_at TEXT,
    icon TEXT,
    list_type TEXT,
    custom_fields JSONB,
    sync_status_id INTEGER,
    sync_status_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS clickup.tasks (
    id TEXT PRIMARY KEY,
    name TEXT,
    status TEXT,
    orderindex INTEGER,
    priority TEXT,
    assignees JSONB,
    creator TEXT,
    due_date TIMESTAMP,
    start_date TIMESTAMP,
    date_created TIMESTAMP,
    date_updated TIMESTAMP,
    date_closed TIMESTAMP,
    closed BOOLEAN,
    archived BOOLEAN,
    url TEXT,
    list_id TEXT,
    list_name TEXT,
    folder_id TEXT,
    space_id BIGINT,
    custom_id TEXT,
    parent TEXT,
    tags JSONB,
    checklists JSONB,
    custom_fields JSONB,
    team_id TEXT,
    points FLOAT,
    time_estimate BIGINT,
    time_spent BIGINT,
    duration_hours FLOAT,
    dependencies JSONB,
    linked_tasks JSONB,
    subtasks JSONB,
    attachments JSONB,
    comments JSONB,
    description TEXT,
    text_content TEXT,
    created_by TEXT,
    updated_by TEXT,
    recurring BOOLEAN,
    template_id TEXT,
    time_in_status JSONB,
    time_tracking JSONB,
    reminders JSONB,
    watchers JSONB,
    parent_ids JSONB,
    subtask_ids JSONB,
    linked_task_ids JSONB,
    permission_level TEXT,
    list_type TEXT,
    start_time BIGINT,
    due_time BIGINT,
    date_done TEXT,
    sync_status_id INTEGER,
    sync_status_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS clickup.time_entries (
    timesheet_id SERIAL PRIMARY KEY,
    clickup_time_entry_id TEXT UNIQUE,
    user_id BIGINT,
    task_id TEXT,
    billable BOOLEAN,
    start_time BIGINT,
    end_time BIGINT,
    duration BIGINT,
    duration_hours FLOAT,
    start_datetime TIMESTAMP,
    end_datetime TIMESTAMP,
    description TEXT,
    source TEXT,
    at BIGINT,
    is_locked BOOLEAN,
    approval_id TEXT,
    task_url TEXT,
    task_name TEXT,
    task_status TEXT,
    task_status_type TEXT,
    task_status_color TEXT,
    task_status_orderindex INTEGER,
    task_custom_type INTEGER,
    list_id TEXT,
    folder_id TEXT,
    space_id BIGINT,
    wid TEXT,
    tags JSONB,
    sync_status_id INTEGER,
    sync_status_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS clickup.national_holidays (
    date DATE PRIMARY KEY,
    name TEXT
);

-- Raw ClickUp webhook events, written by the clickup-webhook Edge Function
-- (in public because PostgREST only exposes that schema to the function).
CREATE TABLE IF NOT EXISTS public.clickup_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    event_type TEXT,
    task_id TEXT,
    webhook_id TEXT,
    metadata JSONB,
    raw_payload JSONB
);
ALTER TABLE public.clickup_events ENABLE ROW LEVEL SECURITY;

-- Foreign keys. Deliberately NO FKs from time_entries to tasks/lists: the
-- ClickUp time-entries endpoint can return entries on tasks outside the synced
-- hierarchy (personal spaces, deleted lists); views LEFT JOIN instead.
DO $$ BEGIN
    ALTER TABLE clickup.spaces
        ADD CONSTRAINT fk_spaces_sync_status
        FOREIGN KEY (sync_status_id) REFERENCES clickup.sync_status(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.team_members
        ADD CONSTRAINT fk_team_members_sync_status
        FOREIGN KEY (sync_status_id) REFERENCES clickup.sync_status(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.folders
        ADD CONSTRAINT fk_folders_space_id
        FOREIGN KEY (space_id) REFERENCES clickup.spaces(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.folders
        ADD CONSTRAINT fk_folders_sync_status
        FOREIGN KEY (sync_status_id) REFERENCES clickup.sync_status(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.lists
        ADD CONSTRAINT fk_lists_folder_id
        FOREIGN KEY (folder_id) REFERENCES clickup.folders(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.lists
        ADD CONSTRAINT fk_lists_space_id
        FOREIGN KEY (space_id) REFERENCES clickup.spaces(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.lists
        ADD CONSTRAINT fk_lists_sync_status
        FOREIGN KEY (sync_status_id) REFERENCES clickup.sync_status(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.tasks
        ADD CONSTRAINT fk_tasks_list_id
        FOREIGN KEY (list_id) REFERENCES clickup.lists(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.tasks
        ADD CONSTRAINT fk_tasks_space_id
        FOREIGN KEY (space_id) REFERENCES clickup.spaces(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.tasks
        ADD CONSTRAINT fk_tasks_sync_status
        FOREIGN KEY (sync_status_id) REFERENCES clickup.sync_status(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.time_entries
        ADD CONSTRAINT fk_time_entries_user_id
        FOREIGN KEY (user_id) REFERENCES clickup.team_members(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

DO $$ BEGIN
    ALTER TABLE clickup.time_entries
        ADD CONSTRAINT fk_time_entries_sync_status
        FOREIGN KEY (sync_status_id) REFERENCES clickup.sync_status(id);
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

-- Indexes for the reporting views
CREATE INDEX IF NOT EXISTS idx_time_entries_user_start ON clickup.time_entries (user_id, start_datetime);
CREATE INDEX IF NOT EXISTS idx_time_entries_task ON clickup.time_entries (task_id);
CREATE INDEX IF NOT EXISTS idx_time_entries_folder ON clickup.time_entries (folder_id);
CREATE INDEX IF NOT EXISTS idx_tasks_list ON clickup.tasks (list_id);
CREATE INDEX IF NOT EXISTS idx_tasks_folder ON clickup.tasks (folder_id);

-- RLS: the sync connects as the table owner (bypasses RLS); the Supabase anon
-- key gets no policies and therefore no access.
ALTER TABLE clickup.sync_status ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.spaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.team_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.employees ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.folders ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.lists ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.tasks ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.time_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE clickup.national_holidays ENABLE ROW LEVEL SECURITY;
