from dataclasses import dataclass
from typing import Annotated, Any, Self

from pydantic import AfterValidator, BaseModel, Field, model_validator

from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin

DESCRIPTION_SUFFIX = '.box.json'
MAX_PATH_LENGTH = 512
MAX_DIRECTORY_DEPTH = 20


def _validate_path_components(path: str) -> str:
    if path.count('/') > MAX_DIRECTORY_DEPTH:
        msg = f'expected at most {MAX_DIRECTORY_DEPTH} directories'
        raise ValueError(msg)
    if '\\' in path or '\x00' in path or any(part in ('', '.', '..') for part in path.split('/')):
        msg = 'expected a relative file path without empty, dot or parent components'
        raise ValueError(msg)
    return path


WorkingCopyPath = Annotated[str, Field(max_length=MAX_PATH_LENGTH), AfterValidator(_validate_path_components)]
Sha256Hex = Annotated[str, Field(pattern=r'^[0-9a-f]{64}$')]


@dataclass(frozen=True)
class FileSet:
    source_id: PyObjectId
    file_set_id: PyObjectId


class FileModel(CreatedModifiedMixin, IDMixin):
    source_id: PyObjectId
    file_set_id: PyObjectId
    content_id: PyObjectId
    path: str = Field(min_length=1)
    sha256: Sha256Hex
    size: int = Field(ge=0, strict=True)
    meta: dict[str, Any] | None = Field(default=None, repr=False)

    @model_validator(mode='after')
    def validate_template_meta(self) -> Self:
        if self.path.endswith(DESCRIPTION_SUFFIX) != (self.meta is not None):
            msg = f'Template metadata is required for {DESCRIPTION_SUFFIX} files and forbidden for other files'
            raise ValueError(msg)
        return self


class FileCreateSchema(BaseModel):
    source_id: PyObjectId
    file_set_id: PyObjectId
    path: WorkingCopyPath
    content_id: PyObjectId
    sha256: Sha256Hex
    size: int
    meta: dict[str, Any] | None = None


class FileUpdateSchema(BaseModel):
    content_id: PyObjectId
    sha256: Sha256Hex
    size: int
    meta: dict[str, Any] | None = None


class PathProjectionSchema(BaseModel):
    path: str


class TreeEntrySchema(BaseModel):
    name: str
    path: str
    children: list[Self] | None = None
