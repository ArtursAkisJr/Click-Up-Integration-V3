"""Sync ClickUp time entries for a date window.

Replaces sync_ytd_time_entries_all_users.py and
sync_prev_year_time_entries_all_users.py. Default window covers January 1st of
the PREVIOUS year through tomorrow, so history is never lost at year boundaries.

Usage:
    python sync_scripts/sync_time_entries.py                # full window
    python sync_scripts/sync_time_entries.py --days 14      # rolling window
    python sync_scripts/sync_time_entries.py --reconcile    # also delete DB rows
                                                            # removed in ClickUp
"""
import argparse
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.clickup_client import ClickUpClient
from common.db import get_connection
from common.sync_status import record_sync
from supabase_upload.time_entries_upload import upload_time_entries_to_supabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_all_user_ids():
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute('SELECT id FROM clickup.team_members')
        return [str(row[0]) for row in cur.fetchall()]


def transform_time_entry(entry):
    def ms_to_iso(ms):
        return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).isoformat() if ms else None

    entry['start_time'] = int(entry['start']) if entry.get('start') else None
    entry['end_time'] = int(entry['end']) if entry.get('end') else None
    # Running timers report negative duration; keep the raw value, reporting
    # views filter on duration >= 0.
    entry['duration_hours'] = float(entry['duration']) / 3600000 if entry.get('duration') is not None else None
    entry['start_datetime'] = ms_to_iso(entry.get('start'))
    entry['end_datetime'] = ms_to_iso(entry.get('end'))
    return entry


def reconcile_deletions(fetched_ids, start_dt, end_dt):
    """Delete rows in the window that ClickUp no longer returns."""
    if not fetched_ids:
        logger.warning('Skipping reconciliation: ClickUp returned no entries for the window.')
        return 0
    # start_datetime is a naive UTC timestamp column
    start_dt = start_dt.replace(tzinfo=None)
    end_dt = end_dt.replace(tzinfo=None)
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            '''
            DELETE FROM clickup.time_entries
            WHERE start_datetime >= %s AND start_datetime < %s
              AND duration >= 0
              AND NOT (clickup_time_entry_id = ANY(%s))
            ''',
            (start_dt, end_dt, list(fetched_ids)),
        )
        deleted = cur.rowcount
    if deleted:
        logger.info('Reconciliation removed %d time entries deleted in ClickUp.', deleted)
    return deleted


def sync(start_dt, end_dt, reconcile=False):
    user_ids = get_all_user_ids()
    entries = ClickUpClient().get_time_entries(user_ids, start_dt, end_dt)
    entries = [transform_time_entry(e) for e in entries]
    sync_status_id, ts = record_sync('time_entries', 'SUCCESS', len(entries))
    upload_time_entries_to_supabase(entries, sync_status_id, ts)
    if reconcile:
        reconcile_deletions({e['id'] for e in entries if e.get('id')}, start_dt, end_dt)
    logger.info('Synced %d time entries (%s -> %s).', len(entries), start_dt.date(), end_dt.date())
    return len(entries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--days', type=int, help='Rolling window: last N days only')
    parser.add_argument('--reconcile', action='store_true',
                        help='Delete DB rows in the window that no longer exist in ClickUp')
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    if args.days:
        start_dt = now - timedelta(days=args.days)
    else:
        start_dt = datetime(now.year - 1, 1, 1, tzinfo=timezone.utc)
    end_dt = now + timedelta(days=1)

    try:
        sync(start_dt, end_dt, reconcile=args.reconcile)
    except Exception as e:
        record_sync('time_entries', 'ERROR', 0, str(e))
        logger.error('Error in sync_time_entries: %s', e)
        raise


if __name__ == '__main__':
    main()
