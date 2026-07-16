import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.clickup_client import ClickUpClient
from common.sync_status import record_sync
from supabase_upload.spaces_upload import upload_spaces_to_supabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main():
    try:
        spaces = ClickUpClient().get_spaces()
        sync_status_id, ts = record_sync('spaces', 'SUCCESS', len(spaces))
        upload_spaces_to_supabase(spaces, sync_status_id, ts)
        logger.info('Synced %d spaces.', len(spaces))
    except Exception as e:
        record_sync('spaces', 'ERROR', 0, str(e))
        logger.error('Error in sync_spaces: %s', e)
        raise


if __name__ == '__main__':
    main()
