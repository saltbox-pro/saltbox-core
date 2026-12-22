from pydantic import BaseModel, ConfigDict

from saltbox_sdk.db.mongo.schemas_base import QueryParams, SortParams
from saltbox_sdk.db.schemas_base import SkipLimitParams


class ConfigurationBoxListRequestSchema(SkipLimitParams, QueryParams, SortParams):
    model_config = ConfigDict(extra='ignore')


class VersionResultSchema(BaseModel):
    version: int
