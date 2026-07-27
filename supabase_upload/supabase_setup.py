"""Apply the database schema and reporting views.

Idempotent and non-destructive: executes sql/01_schema.sql, sql/02_migrate_v3.sql
and sql/03_views.sql in order, substituting {{...}} placeholders from common.config.
The old version of this script dropped the clickup schema (and all history) on
every run; never reintroduce that.
"""
import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common import config
from common.db import get_connection

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent.parent / 'sql'

def _sql_id_list(task_ids):
    """Render task IDs as a SQL IN-list literal.

    Falls back to '' rather than NULL when the list is empty: `task_id IN (NULL)`
    is never true but `task_id NOT IN (NULL)` is never true either, which would
    silently zero out every logged hour.
    """
    if not task_ids:
        return "''"
    return ', '.join("'{}'".format(t.replace("'", "''")) for t in task_ids)


PLACEHOLDERS = {
    '{{PROJECT_LIST_ID}}': config.PROJECT_LIST_ID,
    '{{CLIENTS_LIST_ID}}': config.CLIENTS_LIST_ID,
    '{{TZ}}': config.LOCAL_TIMEZONE,
    '{{ABSENCE_TASK_IDS}}': _sql_id_list(config.ABSENCE_TASK_IDS),
}


def render(sql_text):
    for placeholder, value in PLACEHOLDERS.items():
        sql_text = sql_text.replace(placeholder, value)
    return sql_text


def apply_sql_files():
    sql_files = sorted(SQL_DIR.glob('*.sql'))
    if not sql_files:
        raise FileNotFoundError(f'No .sql files found in {SQL_DIR}')
    with get_connection() as conn:
        cur = conn.cursor()
        for sql_file in sql_files:
            logger.info('Applying %s ...', sql_file.name)
            cur.execute(render(sql_file.read_text()))
    logger.info('Schema and views applied successfully.')


if __name__ == '__main__':
    apply_sql_files()
