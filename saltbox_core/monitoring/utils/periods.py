from datetime import UTC, datetime

from saltbox_core.monitoring.schemas.periods import (
    HistoryViewSchema,
    HistoryWindowSchema,
    PeriodProjectionSchema,
    PeriodSchema,
    State,
)


def utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def timeline(
    window: HistoryWindowSchema,
    rows: list[PeriodProjectionSchema],
) -> HistoryViewSchema:
    result: list[PeriodSchema] = []
    cursor = window.start

    def append(status: State, end: datetime) -> None:
        nonlocal cursor
        end = min(end, window.end)
        if end <= cursor:
            return
        if result and result[-1].status == status:
            result[-1].ended_at = end
        else:
            result.append(PeriodSchema(status=status, started_at=cursor, ended_at=end))
        cursor = end

    for row in rows:
        append('unknown', utc(row.started_at))
        end = row.ended_at or window.end
        append(row.status, utc(end))
    append('unknown', window.end)
    return HistoryViewSchema(start=window.start, end=window.end, periods=result)
