"""Central configuration. IDs were previously hard-coded across SQL and scripts."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(dotenv_path=Path(__file__).parent.parent / 'env_real.env', override=True)

CLICKUP_API_KEY = os.getenv('CLICKUP_API_KEY')
CLICKUP_TEAM_ID = os.getenv('CLICKUP_TEAM_ID')

# List that holds one task per project (budget custom fields live here)
PROJECT_LIST_ID = os.getenv('CLICKUP_PROJECT_LIST_ID', '901510836048')
# List that holds one task per client
CLIENTS_LIST_ID = os.getenv('CLICKUP_CLIENTS_LIST_ID', '901509635413')
# Space where per-project work folders are created (folder name == project task name)
PROJECT_SPACE_ID = os.getenv('CLICKUP_PROJECT_SPACE_ID')

# Reporting timezone: time entries are stored in UTC, workdays are local
LOCAL_TIMEZONE = os.getenv('REPORTING_TIMEZONE', 'Europe/Riga')

# Tasks in the "Non Chargeable Activities" list (901510834619) that represent
# absence rather than internal work. Hours logged against these reduce a
# person's available hours instead of counting against their utilization, so a
# month spent on vacation no longer looks like a month of poor performance.
# Everything else in that list (General Admin, Business Development,
# Professional Development, Study leave, ...) is time the person was at work
# and not earning, so it stays in the denominator by design.
ABSENCE_TASK_IDS = [
    task_id.strip()
    for task_id in os.getenv(
        'CLICKUP_ABSENCE_TASK_IDS',
        # Vacation, Sick Leave/PTO, National Holiday
        '86c3d8n14,86c3d8n3c,86c3d8n7p',
    ).split(',')
    if task_id.strip()
]

# Rolling window (days) re-fetched by the incremental sync to catch edits
INCREMENTAL_WINDOW_DAYS = int(os.getenv('INCREMENTAL_WINDOW_DAYS', '14'))
