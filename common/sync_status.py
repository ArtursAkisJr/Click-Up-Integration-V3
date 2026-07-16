"""Sync run bookkeeping in clickup.sync_status (was duplicated in every sync script)."""
from datetime import datetime

from common.db import get_connection


def record_sync(table_name, status, records_processed, error_message=None):
    """Insert a sync_status row; returns (sync_status_id, timestamp)."""
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            '''
            INSERT INTO clickup.sync_status
                (table_name, last_sync_time, sync_status, records_processed, error_message)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id, last_sync_time
            ''',
            (table_name, datetime.now(), status, records_processed, error_message),
        )
        return cur.fetchone()
