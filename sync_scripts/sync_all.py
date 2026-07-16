"""Full nightly sync: workspace structure, tasks, time entries, holidays.

Runs everything in-process (the old version shelled out to each script and
parsed JSON from stdout). Any failure raises, so the workflow reports it.
"""
import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

import sync_spaces
import sync_team_members
import sync_folders
import sync_lists
import sync_tasks
import sync_incremental
import sync_latvia_holidays
from sync_time_entries import sync as sync_time_entries_window

from datetime import datetime, timedelta, timezone

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main():
    sync_incremental.process_webhook_events()
    sync_spaces.main()
    sync_team_members.main()
    sync_folders.main()
    sync_lists.main()
    sync_tasks.main()

    # Full window: Jan 1 of previous year -> tomorrow, with deletion reconcile
    now = datetime.now(timezone.utc)
    start_dt = datetime(now.year - 1, 1, 1, tzinfo=timezone.utc)
    sync_time_entries_window(start_dt, now + timedelta(days=1), reconcile=True)

    sync_latvia_holidays.main()
    logger.info('All syncs completed successfully.')


if __name__ == '__main__':
    main()
