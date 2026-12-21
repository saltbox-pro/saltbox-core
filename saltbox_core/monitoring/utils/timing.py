from datetime import datetime, timedelta

from saltbox_core.config import SETTINGS
from saltbox_core.monitoring.utils.periods import utc

PING_TIMEOUT = 5
RETRY_DELAY = 10


def missed_at(checked_at: datetime | None, now: datetime) -> datetime | None:
    if checked_at is None:
        return None
    due = utc(checked_at) + timedelta(seconds=SETTINGS.master_ping_interval)
    return due if due <= now else None
