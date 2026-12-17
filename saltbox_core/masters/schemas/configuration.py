from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from saltbox_bridge_messages import ConfigurationValues, ControllerConfiguration, MasterStatus, OptionHint
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime

type OperationReason = Literal['timeout', 'transport', 'invalid_response', 'internal']
ConfigurationError = Literal['unavailable', 'invalid_response', 'read_failed', 'invalid_configuration', 'unsupported']


class ConfigurationState(BaseModel):
    request_time_us: int
    checked_at: Iso8601ZDatetime
    confirmed_at: Iso8601ZDatetime | None = None
    error: ConfigurationError | None = None
    revision: int = 0


class OperationStatus(BaseModel):
    operation_id: str
    result: str
    reason: OperationReason | None = None
    action: str
    actor: str
    requested_at: Iso8601ZDatetime


class MasterConfigurationProjection(IDMixin):
    status: MasterStatus
    configuration: ConfigurationState | None = None


type ConfigurationScalar = bool | int | float | str | None


class ConfigurationParameter(BaseModel):
    section: Literal['salt', 'bridge']
    name: str
    values: dict[Literal['running', 'saved'], ConfigurationScalar]
    pending: bool
    kind: str
    options: list[str]
    nullable: bool
    minimum: float | None
    maximum: int | None


class MasterConfigurationView(BaseModel):
    edit_token: str | None = Field(default=None, pattern=r'^[a-f0-9]{64}$')
    catalog: dict[str, OptionHint] | None = None
    editable: bool = False
    operation: OperationStatus | None = None
    revision: int
    checked_at: Iso8601ZDatetime | None
    confirmed_at: Iso8601ZDatetime | None
    error: ConfigurationError | None
    stale: bool
    salt_version: str | None
    bridge_version: str | None
    parameters: list[ConfigurationParameter]


class ConfigurationChange(BaseModel):
    section: Literal['salt', 'bridge']
    name: str
    source: Literal['running', 'saved', 'version']
    values: dict[Literal['before', 'after'], ConfigurationScalar]


class ConfigurationRevisionInfo(BaseModel):
    revision: int
    confirmed_at: Iso8601ZDatetime
    actor: str | None = None
    result: str | None = None
    changes: list[ConfigurationChange]


class ConfigurationPatch(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    section: Literal['salt', 'bridge']
    name: str = Field(pattern=r'^[a-z][a-z0-9_]*$', max_length=96)
    custom: bool = False
    value: ConfigurationScalar


class ConfigurationUpdateRequestSchema(BaseModel):
    edit_token: str | None = Field(default=None, pattern=r'^[a-f0-9]{64}$')
    model_config = ConfigDict(extra='forbid', title='ConfigurationUpdate')
    revision: int = Field(ge=1)
    operation_id: UUID
    action: Literal['save', 'save_apply', 'apply']
    changes: list[ConfigurationPatch] = Field(max_length=192)


class ConfigurationAttempt(OperationStatus):
    actor_name: str | None = None
    request_hash: str
    changes: ConfigurationValues
    finished_at: Iso8601ZDatetime | None = None


class MasterConfigurationModel(IDMixin):
    controller_id: PyObjectId
    revision: int
    snapshot: ControllerConfiguration
    status: Literal['saving', 'saved', 'applying', 'applied', 'failed', 'unconfirmed']
    created_at: Iso8601ZDatetime
    saved_at: Iso8601ZDatetime | None = None
    applied_at: Iso8601ZDatetime | None = None
    attempts: list[ConfigurationAttempt] = Field(default_factory=list)

    @property
    def latest(self) -> ConfigurationAttempt | None:
        return self.attempts[-1] if self.attempts else None

    @property
    def target(self) -> ControllerConfiguration:
        # Keep the actual snapshot for the editor until the controller confirms the save.
        if self.saved_at or not self.latest:
            return self.snapshot
        return self.snapshot.model_copy(update={'saved': self.snapshot.saved.with_changes(self.latest.changes)})

    @property
    def history_time(self) -> Iso8601ZDatetime:
        if self.latest:
            return self.latest.finished_at or self.latest.requested_at
        return self.saved_at or self.created_at
