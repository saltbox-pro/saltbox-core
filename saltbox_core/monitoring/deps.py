from datetime import timedelta
from typing import Annotated

from fastapi import Query
from pydantic import AwareDatetime

from saltbox_core.monitoring.schemas.periods import HistoryWindowSchema
from saltbox_core.monitoring.utils.periods import utc
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.utilities.helpers import utc_now


def history_window(
    start: Annotated[AwareDatetime, Query(alias='from')], end: Annotated[AwareDatetime, Query(alias='to')]
) -> HistoryWindowSchema:
    start, end = utc(start), utc(end)
    now = utc_now()
    if start >= min(end, now) or end - start > timedelta(days=30):
        msg = 'Expected a non-empty interval of up to 30 days starting in the past'
        raise SaltBoxValidationException(msg)
    return HistoryWindowSchema(start=start, end=min(end, now))
