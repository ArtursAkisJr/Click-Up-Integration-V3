import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.clickup_client import ClickUpClient
from common.db import get_connection
from common.sync_status import record_sync
from supabase_upload.folders_upload import upload_folders_to_supabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_synced_spaces():
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute('SELECT id, name FROM clickup.spaces')
        return cur.fetchall()


def main():
    try:
        client = ClickUpClient()
        folders = []
        for space_id, space_name in get_synced_spaces():
            folders.extend(client.get_folders(space_id, space_name))
        sync_status_id, ts = record_sync('folders', 'SUCCESS', len(folders))
        upload_folders_to_supabase(folders, sync_status_id, ts)
        logger.info('Synced %d folders.', len(folders))
    except Exception as e:
        record_sync('folders', 'ERROR', 0, str(e))
        logger.error('Error in sync_folders: %s', e)
        raise


if __name__ == '__main__':
    main()
