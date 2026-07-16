import logging
import sys
from datetime import date
from pathlib import Path

import requests

sys.path.append(str(Path(__file__).parent.parent))

from supabase_upload.holidays_upload import upload_latvia_holidays

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

NAGER_API_TEMPLATE = "https://date.nager.at/api/v3/PublicHolidays/{year}/LV"


def fetch_latvia_holidays(year: int) -> list[dict]:
    url = NAGER_API_TEMPLATE.format(year=year)
    logger.info(f"Fetching Latvia public holidays for {year} from {url}")
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    holidays = resp.json()
    logger.info(f"Fetched {len(holidays)} holidays for {year}")
    return holidays


def main(target_year: int | None = None) -> None:
    """Sync Latvia public holidays into Supabase.

    With target_year, syncs just that year; otherwise syncs the current AND
    next year, because the calendar view extends one year ahead and days
    without holiday rows count as working days.
    """
    years = [target_year] if target_year else [date.today().year, date.today().year + 1]
    for year in years:
        holidays = fetch_latvia_holidays(year)
        inserted = upload_latvia_holidays(holidays)
        logger.info(f"Upserted {inserted} Latvia holidays for {year} into Supabase.")


if __name__ == "__main__":
    main()
