from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict

from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId

type Kind = Literal['master', 'minion']
type State = Literal['available', 'unavailable', 'unknown', 'online', 'offline']


class HistoryWindowSchema(BaseModel):
    start: datetime
    end: datetime


class PeriodProjectionSchema(BaseModel):
    status: State
    started_at: datetime
    ended_at: datetime | None


class PeriodSchema(BaseModel):
    model_config = ConfigDict(title='Period')

    status: State
    started_at: datetime
    ended_at: datetime


# Preserve the component names used by the published API.
type Period = PeriodSchema


class HistoryViewSchema(BaseModel):
    model_config = ConfigDict(title='History')

    start: datetime
    end: datetime
    periods: list[Period]


type History = HistoryViewSchema


class AvailabilityPeriodModel(IDMixin):
    kind: Kind
    subject_id: PyObjectId
    status: State
    started_at: datetime
    ended_at: datetime | None
