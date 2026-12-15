from datetime import datetime, timedelta
from typing import Any

from saltbox_core.monitoring.periods import utc

PING_TIMEOUT = 5
# Allow two scheduler ticks for dispatch, while retaining the original due time as the gap boundary.
DISPATCH = timedelta(seconds=2)
LEASE = timedelta(seconds=PING_TIMEOUT + 3)


def missed_at(row: dict[str, Any], now: datetime) -> datetime | None:
    due = min((utc(row[k]) for k in ('ping_retry', 'ping_due') if row.get(k)), default=None)
    start = row.get('ping_started')
    if not start:
        return utc(due) if due and utc(due) + DISPATCH < now else None
    # A late worker claiming the job cannot move an already missed deadline.
    if due and utc(due) + DISPATCH < utc(start):
        return utc(due)
    if utc(start) + LEASE <= now:
        return min(utc(start), utc(due)) if due else utc(start)
    return None
