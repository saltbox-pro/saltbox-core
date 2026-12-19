from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from saltbox_bridge_messages import MasterStatus, MasterSyncStatus, SshPubKeyModel
from saltbox_sdk.db.mongo.schemas_base import IDMixin, QueryParams, SortParams
from saltbox_sdk.db.schemas_base import CreatedModifiedMixin, SkipLimitParams
from saltbox_sdk.utilities.helpers import Iso8601ZDatetime as TimezoneAwareDatetime


def validate_ssh_pubkey_token(value: str) -> str:
    if not value.isascii() or ' ' in value:
        msg = 'Expected ASCII string with no space symbols'
        raise ValueError(msg)
    return value


def validate_is_ascii(value: str) -> str:
    if not value.isascii():
        msg = 'Expected ASCII string'
        raise ValueError(msg)
    return value


class MasterReadOnlyFieldsMixin(BaseModel):
    master_id: str = Field(title='Master ID', min_length=3)


class MasterSshPubkeysMixin(BaseModel):
    salt_conf_pubkey: SshPubKeyModel
    sshfs_pubkey: SshPubKeyModel


class MasterEditableFieldsMixin(BaseModel):
    title: str = Field(title='Title', min_length=3)
    status: MasterStatus = Field(title='Status', default=MasterStatus.NEW)
    last_sync_timestamp: TimezoneAwareDatetime | None = None
    last_sync_status: MasterSyncStatus = MasterSyncStatus.NEVER


class MasterCreateSchema(
    MasterEditableFieldsMixin,
    MasterReadOnlyFieldsMixin,
    MasterSshPubkeysMixin,
): ...


class MasterUpdateSchema(MasterEditableFieldsMixin):
    model_config = ConfigDict(extra='ignore')


class MasterModel(
    CreatedModifiedMixin,
    MasterEditableFieldsMixin,
    MasterReadOnlyFieldsMixin,
    MasterSshPubkeysMixin,
    IDMixin,
): ...


class MasterMasterIdOnlySchema(IDMixin):
    master_id: str = Field(title='Master ID')


# REST


class MasterRenameSchema(BaseModel):
    model_config = ConfigDict(extra='forbid', str_strip_whitespace=True)

    title: str = Field(title='Title', min_length=3)


class MasterViewSchema(CreatedModifiedMixin, MasterEditableFieldsMixin, MasterReadOnlyFieldsMixin, IDMixin, BaseModel):
    availability: Literal['available', 'unavailable', 'unknown'] = 'unknown'
    availability_checked_at: TimezoneAwareDatetime | None = None
    minions_count: int = Field(title='Minions count', default=0)
    never_active_minions_count: int = Field(title='Never active minions count', default=0)
    not_active_minions_count: int = Field(title='Not active minions count', default=0)


def _check_master_list_fields(value: object) -> None:
    # List access is broader than configuration access. Check before both count and find.
    if isinstance(value, dict):
        for key, child in value.items():
            if key.split('.', 1)[0] in {
                'configuration',
                'salt_version',
                'bridge_version',
                'configuration_desired',
                'configuration_operation',
                '$expr',
                '$where',
                '$jsonSchema',
            }:
                msg = 'Unsupported master list field or expression'
                raise ValueError(msg)
            _check_master_list_fields(child)
    elif isinstance(value, list):
        for child in value:
            _check_master_list_fields(child)


class MasterListBody(SkipLimitParams, QueryParams, SortParams):
    status: MasterStatus | None = Field(title='Status', default=None)

    model_config = ConfigDict(extra='ignore')

    @model_validator(mode='after')
    def check_list_fields(self) -> 'MasterListBody':
        _check_master_list_fields(self.query)
        _check_master_list_fields(self.sort)
        return self


# Permissions


class MastersActions(StrEnum):
    LIST = 'list'
    READ = 'read'
    ACCEPT = 'accept'
    REJECT = 'reject'
    RENAME = 'rename'
