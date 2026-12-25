from enum import StrEnum
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StrictBool, model_validator

from saltbox_core.configuration_boxes.schemas.file import Sha256Hex
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime


class RevisionAction(StrEnum):
    CREATE = 'create'
    LIST = 'list'
    READ = 'read'
    UPDATE = 'update'


class RevisionModel(CreatedModifiedMixin, IDMixin):
    source_id: PyObjectId
    source_version: int = Field(ge=0, strict=True)
    file_set_id: PyObjectId
    checksum: Sha256Hex
    description: str | None
    published: StrictBool


class RevisionCreateSchema(BaseModel):
    source_id: PyObjectId
    source_version: int = Field(ge=0, strict=True)
    file_set_id: PyObjectId
    checksum: Sha256Hex
    description: str | None = None
    published: bool = False


class RevisionUpdateSchema(BaseModel):
    description: str | None = None
    published: StrictBool = False


class RevisionCreateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')
    description: str | None = None


class RevisionUpdateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')
    description: str | None = None
    published: StrictBool = False

    @model_validator(mode='after')
    def validate_changes(self) -> Self:
        if not self.model_fields_set:
            msg = 'Provide description or published'
            raise ValueError(msg)
        return self


class RevisionViewSchema(IDMixin):
    description: str | None
    created: Iso8601ZDatetime
    source_version: int
    checksum: Sha256Hex
    published: bool


class RevisionCreateResultSchema(BaseModel):
    status_code: Literal[200, 201]
    revision: RevisionViewSchema


class RevisionCreateErrorSchema(BaseModel):
    status_code: int
    detail: str
