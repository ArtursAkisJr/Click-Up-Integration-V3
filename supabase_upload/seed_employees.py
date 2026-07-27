"""Seed clickup.employees, the hand-maintained HR input to the utilization views.

ClickUp has no concept of contracted hours or employment dates, so this cannot be
synced -- it is edited here and applied deliberately. Idempotent: the table is
rewritten from EMPLOYEES on every run, so correcting a date means editing the
list and re-running, not writing UPDATE statements.

Rows are employment PERIODS, not people. A change in contracted hours closes one
period and opens the next, which keeps history correct instead of retroactively
restating it. Periods for one user must not overlap.

Anyone absent from this list is treated as full-time (40 h/week) from their first
time entry, so only exceptions need listing: someone part-time, someone who left,
or anyone whose real start date differs from when they began logging time.
"""
import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from common.db import get_connection

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# (user_id, start_date, end_date, weekly_hours, notes)
# start_date None -> fall back to the user's first time entry.
# end_date   None -> still employed.
EMPLOYEES = [
    # Elza Strausa: joined January 2026 part-time at half hours, moved to
    # full-time on the first working day of August 2026 (Aug 1-2 are a weekend).
    # Two periods rather than one edited row, so her part-time months keep being
    # measured against part-time capacity.
    (106500753, '2026-01-05', '2026-07-31', 20, 'Elza Strausa - part-time (0.5 FTE)'),
    (106500753, '2026-08-03', None, 40, 'Elza Strausa - full-time from 1st working day of Aug 2026'),

    # Ieva Simane: left; last logged day was 2026-03-13. Without an end_date she
    # kept accruing 136-184 h of capacity a month against zero logged hours.
    (164570562, None, '2026-03-13', 40, 'Ieva Simane - left, end date = last logged day'),
]

# Everyone else is full-time from their first time entry, which is the view's
# default, so Arturs Akis and Ieva Kustova need no row. kristine.berzina@
# rigacapital.com is external and has never logged time; she is already absent
# from every view and must stay unlisted.


def seed():
    with get_connection() as conn:
        cur = conn.cursor()

        cur.execute('SELECT COUNT(*) FROM clickup.employees')
        before = cur.fetchone()[0]

        cur.execute('DELETE FROM clickup.employees')
        cur.executemany(
            """
            INSERT INTO clickup.employees
                (user_id, start_date, end_date, weekly_hours, notes)
            VALUES (%s, %s, %s, %s, %s)
            """,
            EMPLOYEES,
        )

        # Overlapping periods would silently double a person's capacity, so fail
        # the run (rolling back the DELETE) rather than publish bad utilization.
        cur.execute('SELECT * FROM public.clickup_check_employee_periods')
        overlaps = cur.fetchall()
        if overlaps:
            raise ValueError(f'Overlapping employment periods, aborting: {overlaps}')

        # Every row must point at a real synced member, or its hours silently
        # never reach the views.
        cur.execute(
            """
            SELECT e.user_id FROM clickup.employees e
            LEFT JOIN clickup.team_members tm ON tm.id = e.user_id
            WHERE tm.id IS NULL
            """
        )
        unknown = [r[0] for r in cur.fetchall()]
        if unknown:
            raise ValueError(f'user_id not in clickup.team_members: {unknown}')

        logger.info('clickup.employees: %d rows -> %d rows', before, len(EMPLOYEES))
        for user_id, start, end, hours, notes in EMPLOYEES:
            logger.info(
                '  %s  %s .. %s  %s h/week  %s',
                user_id, start or '(first entry)', end or '(open)', hours, notes,
            )


if __name__ == '__main__':
    seed()
