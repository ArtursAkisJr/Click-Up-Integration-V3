import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.clickup_client import ClickUpClient
from common.sync_status import record_sync
from supabase_upload.team_members_upload import upload_team_members_to_supabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main():
    try:
        members = ClickUpClient().get_team_members()
        sync_status_id, ts = record_sync('team_members', 'SUCCESS', len(members))
        upload_team_members_to_supabase(members, sync_status_id, ts)
        logger.info('Synced %d team members.', len(members))
    except Exception as e:
        record_sync('team_members', 'ERROR', 0, str(e))
        logger.error('Error in sync_team_members: %s', e)
        raise


if __name__ == '__main__':
    main()
