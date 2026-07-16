import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.clickup_client import ClickUpClient
from common.db import get_connection
from common.sync_status import record_sync
from supabase_upload.tasks_upload import upload_tasks_to_supabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_synced_lists():
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute('SELECT id, name FROM clickup.lists')
        return cur.fetchall()


def main():
    try:
        client = ClickUpClient()
        tasks = []
        for list_id, list_name in get_synced_lists():
            tasks.extend(client.get_tasks_for_list(list_id, list_name))
        sync_status_id, ts = record_sync('tasks', 'SUCCESS', len(tasks))
        upload_tasks_to_supabase(tasks, sync_status_id, ts)
        logger.info('Synced %d tasks.', len(tasks))
    except Exception as e:
        record_sync('tasks', 'ERROR', 0, str(e))
        logger.error('Error in sync_tasks: %s', e)
        raise


if __name__ == '__main__':
    main()
