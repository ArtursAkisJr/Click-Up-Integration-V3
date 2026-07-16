import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from psycopg2.extras import execute_values

sys.path.append(str(Path(__file__).parent.parent))

from common.db import get_connection

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BATCH_SIZE = 500

# Column order for clickup.tasks (see sql/01_schema.sql). The ~45 date_*_changed
# columns from V3 were dropped: the ClickUp API never returns them.
COLUMNS = [
    'id', 'name', 'status', 'orderindex', 'priority', 'assignees', 'creator',
    'due_date', 'start_date', 'date_created', 'date_updated', 'date_closed',
    'closed', 'archived', 'url', 'list_id', 'list_name', 'folder_id', 'space_id',
    'custom_id', 'parent', 'tags', 'checklists', 'custom_fields', 'team_id',
    'points', 'time_estimate', 'time_spent', 'duration_hours', 'dependencies',
    'linked_tasks', 'subtasks', 'attachments', 'comments', 'description',
    'text_content', 'created_by', 'updated_by', 'recurring', 'template_id',
    'time_in_status', 'time_tracking', 'reminders', 'watchers', 'parent_ids',
    'subtask_ids', 'linked_task_ids', 'permission_level', 'list_type',
    'start_time', 'due_time', 'date_done',
    'sync_status_id', 'sync_status_timestamp',
]

TIMESTAMP_COLUMNS = {'due_date', 'start_date', 'date_created', 'date_updated', 'date_closed'}


def parse_unix_ms_to_datetime(val):
    try:
        if val is None or val == '' or int(val) == 0:
            return None
        return datetime.fromtimestamp(int(val) / 1000, tz=timezone.utc).replace(tzinfo=None)
    except (TypeError, ValueError):
        return None


def upload_tasks_to_supabase(tasks, sync_status_id, sync_status_timestamp):
    records = []
    for task in tasks:
        time_spent = task.get('time_spent')
        task = dict(task)
        task['duration_hours'] = float(time_spent) / 3600000 if time_spent not in (None, '', 0) else None
        task['sync_status_id'] = sync_status_id
        task['sync_status_timestamp'] = sync_status_timestamp
        records.append(tuple(
            parse_unix_ms_to_datetime(task.get(col)) if col in TIMESTAMP_COLUMNS else task.get(col)
            for col in COLUMNS
        ))

    update_clause = ', '.join(f'{col} = EXCLUDED.{col}' for col in COLUMNS if col != 'id')
    insert_sql = f'''
        INSERT INTO clickup.tasks ({', '.join(COLUMNS)})
        VALUES %s
        ON CONFLICT (id) DO UPDATE SET {update_clause}
    '''

    with get_connection() as conn:
        cur = conn.cursor()
        for i in range(0, len(records), BATCH_SIZE):
            execute_values(cur, insert_sql, records[i:i + BATCH_SIZE])
    logger.info('Uploaded %d tasks to Supabase.', len(records))
