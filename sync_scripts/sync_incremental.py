"""Lightweight incremental sync, meant to run frequently (hourly workflow).

1. Processes unhandled webhook events from public.clickup_events:
   taskDeleted -> removes the task and its time entries.
   (Everything else is covered by the re-fetch below; events are marked
   processed either way.)
2. Re-fetches all tasks (cheap at current workspace size) and upserts.
3. Re-fetches time entries for a rolling window and upserts + reconciles.

The webhook Edge Function only captures events; this script is what applies
them to the clickup schema, so freshness is bounded by the workflow cadence.
"""
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common import config
from common.db import get_connection

import sync_tasks
import sync_time_entries

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def process_webhook_events():
    """Apply deletions recorded by the webhook and mark all events processed."""
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            '''
            SELECT DISTINCT task_id FROM public.clickup_events
            WHERE processed_at IS NULL
              AND event_type = 'taskDeleted'
              AND task_id IS NOT NULL
            '''
        )
        deleted_task_ids = [row[0] for row in cur.fetchall()]

        if deleted_task_ids:
            cur.execute(
                'DELETE FROM clickup.time_entries WHERE task_id = ANY(%s)',
                (deleted_task_ids,),
            )
            cur.execute(
                'DELETE FROM clickup.tasks WHERE id = ANY(%s)',
                (deleted_task_ids,),
            )
            logger.info('Removed %d tasks deleted in ClickUp.', len(deleted_task_ids))

        cur.execute('UPDATE public.clickup_events SET processed_at = NOW() WHERE processed_at IS NULL')
        logger.info('Marked %d webhook events processed.', cur.rowcount)


def main():
    process_webhook_events()
    sync_tasks.main()

    now = datetime.now(timezone.utc)
    start_dt = now - timedelta(days=config.INCREMENTAL_WINDOW_DAYS)
    sync_time_entries.sync(start_dt, now + timedelta(days=1), reconcile=True)
    logger.info('Incremental sync completed.')


if __name__ == '__main__':
    main()
