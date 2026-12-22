from enum import StrEnum
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin

SourceTitle = Annotated[str, Field(pattern=r'\S')]


class SourceAction(StrEnum):
    CREATE = 'create'
    LIST = 'list'
    READ = 'read'
    UPDATE = 'update'
    DELETE = 'delete'


class SourceModel(CreatedModifiedMixin, IDMixin):
    title: SourceTitle
    description: str | None = None
    file_set_id: PyObjectId
    version: int = Field(default=0, ge=0, strict=True)


class SourceCreateSchema(BaseModel):
    title: SourceTitle
    description: str | None
    file_set_id: PyObjectId
    version: int = 0


class SourceUpdateSchema(BaseModel):
    title: SourceTitle
    description: str | None


class SourceCreateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')
    title: SourceTitle
    description: str | None = None


class SourceUpdateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')
    title: SourceTitle | None = None
    description: str | None = None

    @model_validator(mode='after')
    def validate_changes(self) -> Self:
        if not self.model_fields_set or ('title' in self.model_fields_set and self.title is None):
            msg = 'Provide a non-empty title or change description'
            raise ValueError(msg)
        return self


class SourceViewSchema(IDMixin):
    title: str
    description: str | None
    version: int


class SourceCreateResultSchema(BaseModel):
    id: PyObjectId
    version: int
