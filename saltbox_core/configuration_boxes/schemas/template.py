from typing import Any, Self

from jsonschema.exceptions import SchemaError
from pydantic import AliasPath, BaseModel, ConfigDict, Field, computed_field, field_validator, model_validator

from saltbox_core.config import SETTINGS
from saltbox_core.configuration_boxes.utils import TemplatePath
from saltbox_sdk.db.mongo.schemas_base import IDMixin, MongoQuery
from saltbox_sdk.utilities.json_schema import JsonSchemaValidator  # type: ignore[attr-defined]


class TemplateDefaultsSchema(BaseModel):
    model_config = ConfigDict(extra='allow', strict=True)
    batch_size: int | None = Field(default=None, ge=0)
    max_jobs_count_at_same_time: int | None = Field(default=None, ge=1)
    max_retries: int | None = Field(default=None, ge=0)
    retry_delay: int | None = Field(default=None, ge=0)
    ttl: int | None = Field(default=None, ge=0, le=SETTINGS.jobs_max_ttl)


class TemplateMetaSchema(BaseModel):
    model_config = ConfigDict(extra='allow')
    fun: str = Field(pattern=r'^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$')
    title: str | dict[str, str] = ''
    description: str | dict[str, str] = ''
    json_schema: dict[str, Any]
    ui_schema: dict[str, Any] = Field(default_factory=dict)
    query: MongoQuery = Field(default_factory=dict)
    i18n: dict[str, dict[str, str]] = Field(default_factory=dict)
    defaults: TemplateDefaultsSchema | None = None
    secret_pillars: list[str] = Field(default_factory=list)

    @field_validator('json_schema')
    @classmethod
    def validate_schema(cls, schema: dict[str, Any]) -> dict[str, Any]:
        try:
            JsonSchemaValidator.check_schema(schema)
        except SchemaError as exc:
            path = '.'.join(str(part) for part in exc.absolute_path)
            msg = f'{path or "root"}: invalid JSON Schema ({exc.validator})'
            raise ValueError(msg) from None
        except (OverflowError, RecursionError):
            msg = 'JSON Schema exceeds validator limits'
            raise ValueError(msg) from None
        return schema

    @model_validator(mode='after')
    def reject_reserved_fields(self) -> Self:
        for name in ('file_name', 'directory', 'sls_raw'):
            if name in self.model_fields_set:
                msg = f'{name} is not allowed inside meta'
                raise ValueError(msg)
        return self


class TemplateCreateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')
    file_name: str
    directory: str | None = None
    sls_raw: str | None = Field(default=None, repr=False)
    meta: TemplateMetaSchema = Field(repr=False)


class TemplateUpdateRequestSchema(BaseModel):
    model_config = ConfigDict(extra='forbid')
    sls_raw: str = Field(repr=False)
    meta: TemplateMetaSchema = Field(repr=False)


class TemplateResultSchema(IDMixin):
    version: int


class TemplateViewSchema(IDMixin):
    path: str
    # The SDK projects dotted aliases. MongoDB returns those values nested under meta.
    fun: str = Field(alias='meta.fun', validation_alias=AliasPath('meta', 'fun'), serialization_alias='fun')
    title: str | dict[str, str] | None = Field(
        default=None, alias='meta.title', validation_alias=AliasPath('meta', 'title'), serialization_alias='title'
    )
    description: str | dict[str, str] | None = Field(
        default=None,
        alias='meta.description',
        validation_alias=AliasPath('meta', 'description'),
        serialization_alias='description',
    )
    i18n: dict[str, dict[str, str]] | None = Field(
        default=None, alias='meta.i18n', validation_alias=AliasPath('meta', 'i18n'), serialization_alias='i18n'
    )

    @computed_field  # type: ignore[prop-decorator]
    @property
    def name(self) -> str:
        return TemplatePath.from_description(self.path).name


class TemplateDetailSchema(IDMixin):
    path: str
    meta: dict[str, Any]
    sls_content: str | None
    version: int

    @computed_field  # type: ignore[prop-decorator]
    @property
    def name(self) -> str:
        return TemplatePath.from_description(self.path).name


class RevisionTemplateDetailSchema(IDMixin):
    path: str
    meta: dict[str, Any]
    sls_content: str | None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def name(self) -> str:
        return TemplatePath.from_description(self.path).name
