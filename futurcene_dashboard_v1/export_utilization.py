"""Export utilization to Excel, overall and per employee, for a fiscal year.

Fiscal year runs July-June and is named for the calendar year it ends in, matching
clickup_dim_calendar: FY2027 is 2026-07-01 to 2027-06-30.

Capacity is counted only up to today, never to the end of the month. A month in
progress otherwise carries its full contracted hours while holding only the hours
logged so far, which reads as a utilization collapse that has not happened.

Usage:
    python futurcene_dashboard_v1/export_utilization.py
    python futurcene_dashboard_v1/export_utilization.py --fiscal-year 2026
    python futurcene_dashboard_v1/export_utilization.py --output C:/tmp/util.xlsx
"""
import argparse
import logging
import sys
from datetime import date
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

from common import config
from common.db import connect

logging.basicConfig(level=logging.INFO, format='%(message)s')
logger = logging.getLogger(__name__)

ABSENCE = ', '.join("'%s'" % t.replace("'", "''") for t in config.ABSENCE_TASK_IDS) or "''"
NOT_ABSENCE = f'(ts.task_id IS NULL OR ts.task_id NOT IN ({ABSENCE}))'

HEADER_FILL = PatternFill('solid', fgColor='1F3864')
TOTAL_FILL = PatternFill('solid', fgColor='D9E2F3')
HEADER_FONT = Font(bold=True, color='FFFFFF', size=11)
TOTAL_FONT = Font(bold=True)
THIN = Side(style='thin', color='BFBFBF')
BORDER = Border(bottom=THIN)


def fiscal_bounds(fiscal_year):
    return date(fiscal_year - 1, 7, 1), date(fiscal_year, 6, 30)


def current_fiscal_year(today=None):
    today = today or date.today()
    return today.year + 1 if today.month >= 7 else today.year


SUMMARY_SQL = f"""
WITH b AS (
    SELECT %(start)s::date AS fy_start,
           LEAST(%(end)s::date, CURRENT_DATE) AS as_of
),
cap AS (
    SELECT sh.user_id,
           SUM(sh.gross_standard_hours) AS capacity,
           SUM(sh.absence_hours)        AS absence,
           SUM(sh.final_standard_hours) AS available
    FROM public.clickup_fact_standardhours sh, b
    WHERE sh.date BETWEEN b.fy_start AND b.as_of
    GROUP BY 1
),
work AS (
    SELECT ts.user_id,
           SUM(ts.duration_hours) FILTER (WHERE {NOT_ABSENCE}) AS logged,
           SUM(ts.duration_hours) FILTER (
               WHERE ts.billable AND {NOT_ABSENCE}) AS billable
    FROM public.clickup_fact_timesheet ts, b
    WHERE ts.local_date BETWEEN b.fy_start AND b.as_of
      AND ts.user_id IS NOT NULL
    GROUP BY 1
)
SELECT COALESCE(NULLIF(tm.username, ''), tm.email, cap.user_id::text) AS employee,
       ROUND(cap.capacity::numeric, 1)                  AS capacity_h,
       ROUND(cap.absence::numeric, 1)                   AS absence_h,
       ROUND(cap.available::numeric, 1)                 AS available_h,
       ROUND(COALESCE(w.logged, 0)::numeric, 1)         AS logged_h,
       ROUND(COALESCE(w.billable, 0)::numeric, 1)       AS billable_h,
       ROUND((COALESCE(w.logged, 0) - COALESCE(w.billable, 0))::numeric, 1) AS nonbillable_h,
       ROUND((100.0 * COALESCE(w.billable, 0) / NULLIF(cap.available, 0))::numeric, 1) AS billable_pct,
       ROUND((100.0 * COALESCE(w.logged, 0)   / NULLIF(cap.available, 0))::numeric, 1) AS logged_pct
FROM cap
LEFT JOIN work w ON w.user_id = cap.user_id
LEFT JOIN clickup.team_members tm ON tm.id = cap.user_id
WHERE cap.capacity > 0 OR COALESCE(w.logged, 0) > 0
ORDER BY employee;
"""

MONTHLY_SQL = f"""
WITH b AS (
    SELECT %(start)s::date AS fy_start,
           LEAST(%(end)s::date, CURRENT_DATE) AS as_of
),
cap AS (
    SELECT sh.user_id,
           DATE_TRUNC('month', sh.date)::date AS month_start,
           SUM(sh.gross_standard_hours) AS capacity,
           SUM(sh.absence_hours)        AS absence,
           SUM(sh.final_standard_hours) AS available,
           MAX(sh.date)                 AS counted_to
    FROM public.clickup_fact_standardhours sh, b
    WHERE sh.date BETWEEN b.fy_start AND b.as_of
    GROUP BY 1, 2
),
work AS (
    SELECT ts.user_id,
           DATE_TRUNC('month', ts.local_date)::date AS month_start,
           SUM(ts.duration_hours) FILTER (WHERE {NOT_ABSENCE}) AS logged,
           SUM(ts.duration_hours) FILTER (
               WHERE ts.billable AND {NOT_ABSENCE}) AS billable
    FROM public.clickup_fact_timesheet ts, b
    WHERE ts.local_date BETWEEN b.fy_start AND b.as_of
      AND ts.user_id IS NOT NULL
    GROUP BY 1, 2
)
SELECT COALESCE(NULLIF(tm.username, ''), tm.email, cap.user_id::text) AS employee,
       TO_CHAR(cap.month_start, 'YYYY-MM')              AS month,
       'FQ' || CASE
                 WHEN EXTRACT(MONTH FROM cap.month_start) BETWEEN 7 AND 9 THEN 1
                 WHEN EXTRACT(MONTH FROM cap.month_start) BETWEEN 10 AND 12 THEN 2
                 WHEN EXTRACT(MONTH FROM cap.month_start) BETWEEN 1 AND 3 THEN 3
                 ELSE 4 END                             AS fiscal_quarter,
       ROUND(cap.capacity::numeric, 1)                  AS capacity_h,
       ROUND(cap.absence::numeric, 1)                   AS absence_h,
       ROUND(cap.available::numeric, 1)                 AS available_h,
       ROUND(COALESCE(w.logged, 0)::numeric, 1)         AS logged_h,
       ROUND(COALESCE(w.billable, 0)::numeric, 1)       AS billable_h,
       ROUND((100.0 * COALESCE(w.billable, 0) / NULLIF(cap.available, 0))::numeric, 1) AS billable_pct,
       ROUND((100.0 * COALESCE(w.logged, 0)   / NULLIF(cap.available, 0))::numeric, 1) AS logged_pct,
       CASE WHEN cap.counted_to <
                 (cap.month_start + INTERVAL '1 month - 1 day')::date
            THEN 'in progress to ' || cap.counted_to
            ELSE 'complete' END                         AS month_status
FROM cap
LEFT JOIN work w ON w.user_id = cap.user_id AND w.month_start = cap.month_start
LEFT JOIN clickup.team_members tm ON tm.id = cap.user_id
WHERE cap.capacity > 0 OR COALESCE(w.logged, 0) > 0
ORDER BY employee, cap.month_start;
"""

ABSENCE_SQL = f"""
WITH b AS (
    SELECT %(start)s::date AS fy_start,
           LEAST(%(end)s::date, CURRENT_DATE) AS as_of
)
SELECT COALESCE(NULLIF(tm.username, ''), tm.email, ts.user_id::text) AS employee,
       t.name                                       AS absence_type,
       COUNT(*)                                     AS entries,
       ROUND(SUM(ts.duration_hours)::numeric, 1)    AS hours_logged
FROM public.clickup_fact_timesheet ts
CROSS JOIN b
JOIN clickup.tasks t ON t.id = ts.task_id
LEFT JOIN clickup.team_members tm ON tm.id = ts.user_id
WHERE ts.local_date BETWEEN b.fy_start AND b.as_of
  AND ts.task_id IN ({ABSENCE})
GROUP BY 1, 2
ORDER BY 1, 4 DESC;
"""

# Columns that hold hours, and those that hold percentages, for number formats.
HOUR_COLS = {'capacity_h', 'absence_h', 'available_h', 'logged_h', 'billable_h',
             'nonbillable_h', 'hours_logged'}
PCT_COLS = {'billable_pct', 'logged_pct'}
SUMMABLE = HOUR_COLS | {'entries'}

PRETTY = {
    'employee': 'Employee', 'capacity_h': 'Capacity (h)', 'absence_h': 'Absence (h)',
    'available_h': 'Available (h)', 'logged_h': 'Logged (h)', 'billable_h': 'Billable (h)',
    'nonbillable_h': 'Non-billable (h)', 'billable_pct': 'Billable util %',
    'logged_pct': 'Logged util %', 'month': 'Month', 'fiscal_quarter': 'Fiscal quarter',
    'month_status': 'Month status', 'absence_type': 'Absence type',
    'entries': 'Entries', 'hours_logged': 'Hours',
}


def fetch(cur, sql, start, end):
    cur.execute(sql, {'start': start, 'end': end})
    cols = [d[0] for d in cur.description]
    return cols, [list(r) for r in cur.fetchall()]


def write_sheet(wb, title, cols, rows, total_row=True):
    ws = wb.create_sheet(title[:31])
    ws.append([PRETTY.get(c, c) for c in cols])
    for cell in ws[1]:
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT
        cell.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)

    for row in rows:
        ws.append([float(v) if hasattr(v, 'is_integer') or type(v).__name__ == 'Decimal'
                   else v for v in row])

    if total_row and rows:
        totals = []
        sums = {}
        for idx, col in enumerate(cols):
            if col in SUMMABLE:
                sums[col] = sum(float(r[idx] or 0) for r in rows)
        for col in cols:
            if col == cols[0]:
                totals.append('TOTAL / OVERALL')
            elif col in SUMMABLE:
                totals.append(round(sums[col], 1))
            elif col == 'billable_pct' and sums.get('available_h'):
                totals.append(round(100.0 * sums['billable_h'] / sums['available_h'], 1))
            elif col == 'logged_pct' and sums.get('available_h'):
                totals.append(round(100.0 * sums['logged_h'] / sums['available_h'], 1))
            else:
                totals.append(None)
        ws.append(totals)
        for cell in ws[ws.max_row]:
            cell.fill = TOTAL_FILL
            cell.font = TOTAL_FONT

    for idx, col in enumerate(cols, start=1):
        letter = get_column_letter(idx)
        fmt = '#,##0.0' if col in HOUR_COLS else ('0.0"%"' if col in PCT_COLS else None)
        for cell in ws[letter][1:]:
            if fmt:
                cell.number_format = fmt
            cell.border = BORDER
        widest = max([len(str(PRETTY.get(col, col)))] +
                     [len(str(r[idx - 1])) for r in rows] or [10])
        ws.column_dimensions[letter].width = min(max(widest + 4, 12), 40)

    ws.freeze_panes = 'B2'
    ws.auto_filter.ref = f'A1:{get_column_letter(len(cols))}{ws.max_row}'
    return ws


def write_notes(wb, fy, fy_start, fy_end, as_of, prior_fy):
    ws = wb.create_sheet('Notes')
    ws.column_dimensions['A'].width = 118
    complete = as_of >= fy_end
    lines = [
        ('Utilization export', True),
        ('', False),
        (f'Generated: {date.today()}', False),
        (f'Reported fiscal year: FY{fy} ({fy_start} to {fy_end})'
         + ('  -- complete.' if complete else f', measured to {as_of}.'), False),
        (f'Comparison fiscal year: FY{prior_fy} ({fiscal_bounds(prior_fy)[0]} to '
         f'{fiscal_bounds(prior_fy)[1]}).', False),
        ('', False),
        ('Fiscal year', True),
        ('July to June, named for the calendar year it ends in, matching clickup_dim_calendar.', False),
    ] + ([
        (f'FY{fy} is complete, so every month on the Monthly sheet is a full month.', False),
        (f'FY{prior_fy} is shown for comparison and starts where time tracking began, so its', False),
        ('early months may cover only part of the year.', False),
    ] if complete else [
        (f'FY{fy} began {fy_start} and currently holds partial data. Read FY{prior_fy} for a', False),
        ('full-year picture; the FY sheets are otherwise built identically.', False),
    ]) + [
        ('', False),
        ('Definitions', True),
        ('Capacity (h)      Contracted hours: working days x 8 h, pro-rated by contracted', False),
        ('                  weekly hours, excluding weekends and Latvian national holidays.', False),
        ('Absence (h)       Vacation, Sick Leave/PTO and National Holiday, capped at each', False),
        ('                  day\'s own capacity.', False),
        ('Available (h)     Capacity minus Absence. Utilization divides by this.', False),
        ('Logged (h)        All time logged except absence, so admin and business', False),
        ('                  development are included -- time at work that did not earn.', False),
        ('Billable util %   Billable / Available. The headline number.', False),
        ('Logged util %     Logged / Available. Above 100% means more logged than contracted.', False),
        ('', False),
        ('How the numbers are bounded', True),
        ('Capacity is counted only to the date above, never to month end, so a month in', False),
        ('progress is not measured against hours nobody has worked yet. The Monthly sheet', False),
        ('flags which months are complete.', False),
        ('', False),
        ('Known caveats', True),
        ('Logged util % exceeds 100% in many months. That predates this export and means', False),
        ('either genuine overtime or duplicate time entries; it is worth investigating.', False),
        ('337 h have been logged against "National Holiday" on days the calendar treats as', False),
        ('normal working days, which suggests gaps in clickup.national_holidays.', False),
        ('kristine.berzina@rigacapital.com is external, has never logged time, and is', False),
        ('excluded from every view.', False),
    ]
    for text, bold in lines:
        ws.append([text])
        if bold:
            ws.cell(row=ws.max_row, column=1).font = Font(bold=True, size=12)
    return ws


def export(fiscal_year, output):
    fy_start, fy_end = fiscal_bounds(fiscal_year)
    prior_fy = fiscal_year - 1
    p_start, p_end = fiscal_bounds(prior_fy)
    as_of = min(fy_end, date.today())

    conn = connect()
    conn.set_session(readonly=True)
    cur = conn.cursor()

    wb = Workbook()
    wb.remove(wb.active)

    for label, (s, e) in ((f'FY{fiscal_year}', (fy_start, fy_end)),
                          (f'FY{prior_fy}', (p_start, p_end))):
        cols, rows = fetch(cur, SUMMARY_SQL, s, e)
        write_sheet(wb, f'Summary {label}', cols, rows)
        logger.info('%s summary: %d employees', label, len(rows))

        cols, rows = fetch(cur, MONTHLY_SQL, s, e)
        write_sheet(wb, f'Monthly {label}', cols, rows, total_row=False)

        cols, rows = fetch(cur, ABSENCE_SQL, s, e)
        write_sheet(wb, f'Absence {label}', cols, rows)

    write_notes(wb, fiscal_year, fy_start, fy_end, as_of, prior_fy)
    conn.close()

    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output)
    logger.info('Wrote %s', output.resolve())
    return output


def main():
    default_fy = current_fiscal_year()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--fiscal-year', type=int, default=default_fy,
                    help=f'fiscal year ending in this calendar year (default {default_fy})')
    ap.add_argument('--output', default=None, help='output .xlsx path')
    args = ap.parse_args()
    output = args.output or f'reports/utilization_FY{args.fiscal_year}.xlsx'
    export(args.fiscal_year, output)


if __name__ == '__main__':
    main()
