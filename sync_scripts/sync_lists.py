import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.clickup_client import ClickUpClient
from common.db import get_connection
from common.sync_status import record_sync
from supabase_upload.lists_upload import upload_lists_to_supabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_synced_structure():
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute('SELECT id, name FROM clickup.spaces')
        spaces = cur.fetchall()
        cur.execute('SELECT id, space_id, space_name FROM clickup.folders')
        folders = cur.fetchall()
    return spaces, folders


def main():
    try:
        client = ClickUpClient()
        spaces, folders = get_synced_structure()
        lists = []
        for folder_id, space_id, space_name in folders:
            lists.extend(client.get_lists_in_folder(folder_id, space_id, space_name))
        for space_id, space_name in spaces:
            lists.extend(client.get_folderless_lists(space_id, space_name))
        sync_status_id, ts = record_sync('lists', 'SUCCESS', len(lists))
        upload_lists_to_supabase(lists, sync_status_id, ts)
        logger.info('Synced %d lists.', len(lists))
    except Exception as e:
        record_sync('lists', 'ERROR', 0, str(e))
        logger.error('Error in sync_lists: %s', e)
        raise


if __name__ == '__main__':
    main()
