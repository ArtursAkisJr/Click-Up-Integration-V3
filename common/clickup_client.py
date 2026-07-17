"""All ClickUp API access in one place.

Replaces the per-entity scripts in clickup_api/ that each duplicated auth,
pagination and error handling, and were invoked via subprocess with JSON
parsed from stdout. Errors raise instead of returning partial data, so a
failed sync is reported as failed rather than silently uploading a subset.
"""
import json
import logging
import time

import requests

from common import config

logger = logging.getLogger(__name__)

BASE_URL = 'https://api.clickup.com/api/v2'
PAGE_SIZE = 100
# Hard stop against endless pagination; raises if ever reached so truncation
# can't pass silently (the old code capped at 50 pages and just stopped).
MAX_PAGES = 1000


class ClickUpClient:
    def __init__(self, api_key=None, team_id=None):
        self.api_key = api_key or config.CLICKUP_API_KEY
        self.team_id = team_id or config.CLICKUP_TEAM_ID
        if not self.api_key:
            raise ValueError('CLICKUP_API_KEY not set')
        if not self.team_id:
            raise ValueError('CLICKUP_TEAM_ID not set')
        self.session = requests.Session()
        self.session.headers.update({
            'Authorization': self.api_key,
            'Content-Type': 'application/json',
        })

    def _get(self, path, params=None, retries=3):
        url = f'{BASE_URL}{path}'
        for attempt in range(retries + 1):
            response = self.session.get(url, params=params, timeout=60)
            if response.status_code == 429 and attempt < retries:
                wait = int(response.headers.get('Retry-After', 30))
                logger.warning('Rate limited on %s, waiting %ss', path, wait)
                time.sleep(wait)
                continue
            response.raise_for_status()
            return response.json()
        raise RuntimeError(f'Exhausted retries for {url}')

    # ── Workspace structure ──────────────────────────────────────────────────

    def get_spaces(self):
        data = self._get(f'/team/{self.team_id}/space')
        return data.get('spaces', [])

    def get_team_members(self):
        data = self._get(f'/team/{self.team_id}')
        members = data.get('team', {}).get('members', [])
        return [
            {
                'id': m.get('user', {}).get('id'),
                'username': m.get('user', {}).get('username'),
                'email': m.get('user', {}).get('email'),
                'color': m.get('user', {}).get('color'),
                'profilePicture': m.get('user', {}).get('profilePicture'),
                'initials': m.get('user', {}).get('initials'),
                'role': m.get('role'),
            }
            for m in members
        ]

    def get_folders(self, space_id, space_name=None):
        data = self._get(f'/space/{space_id}/folder', params={'archived': 'false'})
        return [
            {
                'id': f.get('id'),
                'name': f.get('name'),
                'orderindex': f.get('orderindex'),
                'override_statuses': f.get('override_statuses'),
                'hidden': f.get('hidden'),
                'space_id': f.get('space', {}).get('id'),
                'space_name': f.get('space', {}).get('name') or space_name,
                'task_count': int(f['task_count']) if f.get('task_count') is not None else None,
                'lists': [lst.get('id') for lst in f.get('lists', [])],
            }
            for f in data.get('folders', [])
        ]

    def get_lists_in_folder(self, folder_id, space_id, space_name=None):
        data = self._get(f'/folder/{folder_id}/list')
        return [
            self._flatten_list(lst, folder_id=folder_id, space_id=space_id, space_name=space_name)
            for lst in data.get('lists', [])
        ]

    def get_folderless_lists(self, space_id, space_name=None):
        data = self._get(f'/space/{space_id}/list')
        return [
            self._flatten_list(lst, folder_id=None, space_id=space_id, space_name=space_name)
            for lst in data.get('lists', [])
        ]

    @staticmethod
    def _flatten_list(lst, folder_id, space_id, space_name):
        return {
            'id': lst.get('id'),
            'name': lst.get('name'),
            'orderindex': lst.get('orderindex'),
            'content': lst.get('content'),
            'status': lst.get('status'),
            'priority': lst.get('priority'),
            'assignee': lst.get('assignee'),
            'task_count': lst.get('task_count'),
            'due_date': lst.get('due_date'),
            'start_date': lst.get('start_date'),
            'folder_id': folder_id,
            'space_id': space_id,
            'space_name': space_name,
            'archived': lst.get('archived'),
            'override_statuses': lst.get('override_statuses'),
            'permission_level': lst.get('permission_level'),
            'statuses': lst.get('statuses'),
            'template_id': lst.get('template_id'),
            'public': lst.get('public'),
            'drop_down': lst.get('drop_down'),
            'created_at': lst.get('created_at'),
            'updated_at': lst.get('updated_at'),
            'icon': lst.get('icon'),
            'list_type': lst.get('list_type'),
            'custom_fields': lst.get('custom_fields'),
        }

    # ── Tasks ────────────────────────────────────────────────────────────────

    def get_tasks_for_list(self, list_id, list_name=None, include_closed=True):
        tasks = []
        for page in range(MAX_PAGES):
            data = self._get(f'/list/{list_id}/task', params={
                'page': page,
                'limit': PAGE_SIZE,
                'subtasks': 'true',
                'include_closed': str(include_closed).lower(),
            })
            page_tasks = data.get('tasks', [])
            for task in page_tasks:
                tasks.append(self._flatten_task(task, list_id, list_name))
            if len(page_tasks) < PAGE_SIZE:
                return tasks
        raise RuntimeError(f'Task pagination exceeded {MAX_PAGES} pages for list {list_id}')

    @staticmethod
    def _flatten_task(task, list_id, list_name):
        def as_json(val):
            return json.dumps(val) if val is not None else None

        def safe_int(val):
            try:
                return int(float(val)) if val is not None else None
            except (TypeError, ValueError):
                return None

        status_val = task.get('status')
        status_text = status_val.get('status') if isinstance(status_val, dict) else status_val

        return {
            'id': task.get('id'),
            'name': task.get('name'),
            'status': status_text,
            'orderindex': safe_int(task.get('orderindex')),
            'priority': as_json(task.get('priority')),
            'assignees': as_json(task.get('assignees')),
            'creator': as_json(task.get('creator')),
            'due_date': task.get('due_date'),
            'start_date': task.get('start_date'),
            'date_created': task.get('date_created'),
            'date_updated': task.get('date_updated'),
            'date_closed': task.get('date_closed'),
            'closed': task.get('closed'),
            'archived': task.get('archived'),
            'url': task.get('url'),
            'list_id': list_id,
            'list_name': list_name,
            'folder_id': task.get('folder', {}).get('id') if isinstance(task.get('folder'), dict) else None,
            'space_id': task.get('space', {}).get('id') if isinstance(task.get('space'), dict) else None,
            'custom_id': task.get('custom_id'),
            'parent': task.get('parent'),
            'tags': as_json(task.get('tags')),
            'checklists': as_json(task.get('checklists')),
            'custom_fields': as_json(task.get('custom_fields')),
            'team_id': task.get('team_id'),
            'points': task.get('points'),
            'time_estimate': task.get('time_estimate'),
            'time_spent': task.get('time_spent'),
            'dependencies': as_json(task.get('dependencies')),
            'linked_tasks': as_json(task.get('linked_tasks')),
            'subtasks': as_json(task.get('subtasks')),
            'attachments': as_json(task.get('attachments')),
            'comments': as_json(task.get('comments')),
            'description': task.get('description'),
            'text_content': task.get('text_content'),
            'created_by': task.get('created_by'),
            'updated_by': task.get('updated_by'),
            'recurring': as_json(task.get('recurring')),
            'template_id': task.get('template_id'),
            'time_in_status': as_json(task.get('time_in_status')),
            'time_tracking': as_json(task.get('time_tracking')),
            'reminders': as_json(task.get('reminders')),
            'watchers': as_json(task.get('watchers')),
            'parent_ids': as_json(task.get('parent_ids')),
            'subtask_ids': as_json(task.get('subtask_ids')),
            'linked_task_ids': as_json(task.get('linked_task_ids')),
            'permission_level': task.get('permission_level'),
            'list_type': task.get('list_type'),
            'start_time': task.get('start_time'),
            'due_time': task.get('due_time'),
            'date_done': task.get('date_done'),
        }

    # ── Time entries ─────────────────────────────────────────────────────────

    def get_time_entries(self, user_ids, start_dt, end_dt):
        """Fetch time entries for the given users between two datetimes (UTC)."""
        params = {
            'start_date': int(start_dt.timestamp() * 1000),
            'end_date': int(end_dt.timestamp() * 1000),
        }
        if user_ids:
            params['assignee'] = ','.join(str(u) for u in user_ids)

        entries = []
        seen = set()
        for page in range(MAX_PAGES):
            params['page'] = page
            data = self._get(f'/team/{self.team_id}/time_entries', params=params)
            page_entries = data.get('data', [])
            new_count = 0
            for entry in page_entries:
                entry_id = entry.get('id')
                if entry_id and entry_id not in seen:
                    seen.add(entry_id)
                    entries.append(entry)
                    new_count += 1
            # The endpoint sometimes ignores `page` and returns the whole date
            # range every time — a page with nothing new means we have it all.
            if len(page_entries) < PAGE_SIZE or new_count == 0:
                return entries
        raise RuntimeError(f'Time entry pagination exceeded {MAX_PAGES} pages')
