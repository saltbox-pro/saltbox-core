import json
import os
from base64 import b64decode, b64encode
from functools import cached_property
from typing import ClassVar

from bson import ObjectId
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from pydantic_settings import BaseSettings, SettingsConfigDict
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_sdk.db.mongo.config import get_mongo_db
from saltbox_sdk.migrations.base_migration import BaseMigration
from saltbox_sdk.migrations.exceptions import MigrationError
from saltbox_sdk.migrations.stages.base import BaseMigrationStage, RunPythonMigrationStage

BATCH_SIZE = 500


class _PillarKeySettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=os.environ.get('SALTBOX_ENV_FILE', '.env'), extra='ignore')

    pillars_kek_b64: str = ''
    pillars_kid: str = 'core-kek-v1'

    @cached_property
    def wrapping_key(self) -> AESGCM:
        msg = 'Migration 0005 requires PILLARS_KEK_B64 to contain a base64-encoded 32-byte key for secret pillars'
        try:
            key = b64decode(self.pillars_kek_b64, validate=True)
        except ValueError:
            raise MigrationError(msg) from None
        if len(key) != 32:
            raise MigrationError(msg)
        return AESGCM(key)


def _policy_secret_value(doc: dict, new_env: str, kid: str, kek: AESGCM) -> dict:
    # Pillar envelope v1 authenticates the address twice: once for the value and once for its data key.
    value = doc['value']
    payload = value.get('$enc') if isinstance(value, dict) else None
    wrap_prefix = f'pillars-dek:{kid}:'.encode()
    if isinstance(payload, dict):
        if payload.get('v') != 1 or payload.get('kid') != kid:
            msg = f'Cannot migrate secret pillar {doc["_id"]}: unsupported envelope version or key identifier'
            raise MigrationError(msg)
        old_aad = f'task:{doc["tgt_id"]}:{doc.get("pillarenv", "base")}:{doc["name"]}'.encode()
        try:
            old_key = kek.decrypt(
                b64decode(payload['dek_wrap_nonce_b64'], validate=True),
                b64decode(payload['dek_wrapped_b64'], validate=True),
                wrap_prefix + old_aad,
            )
            plaintext = AESGCM(old_key).decrypt(
                b64decode(payload['nonce_b64'], validate=True), b64decode(payload['ct_b64'], validate=True), old_aad
            )
            value = json.loads(plaintext)
        except (InvalidTag, KeyError, TypeError, ValueError):
            msg = f'Cannot decrypt legacy secret pillar {doc["_id"]} using its stored address and PILLARS_KEK_B64'
            raise MigrationError(msg) from None

    new_aad = f'policy:{doc["tgt_id"]}:{new_env}:{doc["name"]}'.encode()
    data_key = AESGCM.generate_key(256)
    nonce = os.urandom(12)
    wrap_nonce = os.urandom(12)
    plaintext = json.dumps(value, ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()
    ciphertext = AESGCM(data_key).encrypt(nonce, plaintext, new_aad)
    wrapped_key = kek.encrypt(wrap_nonce, data_key, wrap_prefix + new_aad)
    return {
        '$enc': {
            'v': 1,
            'alg': 'A256GCM',
            'kid': kid,
            'nonce_b64': b64encode(nonce).decode('ascii'),
            'ct_b64': b64encode(ciphertext).decode('ascii'),
            'dek_wrap_alg': 'A256GCM',
            'dek_wrap_nonce_b64': b64encode(wrap_nonce).decode('ascii'),
            'dek_wrapped_b64': b64encode(wrapped_key).decode('ascii'),
        },
    }


async def _check_legacy_children(collection: AsyncCollection, field: str, policy_only: list[str]) -> None:
    # Rows already renamed to obj_id are skipped on a retry.
    groups = await collection.aggregate(
        [
            {'$match': {'task_id': {'$exists': True}}},
            {'$group': {'_id': '$task_id', 'codes': {'$addToSet': f'${field}'}, 'obj_id': {'$max': '$obj_id'}}},
            {'$lookup': {'from': 'tasks', 'localField': '_id', 'foreignField': '_id', 'as': 'owner'}},
            {
                '$match': {
                    '$or': [
                        {'obj_id': {'$ne': None}},
                        {'owner': {'$size': 0}},
                        {'owner.task_type': {'$ne': 'policy'}, 'codes': {'$in': policy_only}},
                    ],
                },
            },
            {'$limit': 1},
            {'$project': {'_id': 1}},
        ],
        allowDiskUse=True,
    )
    async for group in groups:
        msg = f'Cannot split {collection.name}: check owner and status codes for task {group["_id"]}'
        raise MigrationError(msg)


async def _move_documents(source: AsyncCollection, target: AsyncCollection, query: dict, *, children: bool) -> None:
    # Each batch is either present in the source or committed to the destination, including on retry.
    async with source.database.client.start_session() as session:
        while True:
            async with await session.start_transaction():
                docs = await source.find(query, session=session).limit(BATCH_SIZE).to_list()
                if not docs:
                    return

                for doc in docs:
                    if children:
                        doc['obj_id'] = doc.pop('task_id')
                    else:
                        del doc['task_type']

                await target.insert_many(docs, session=session)
                await source.delete_many({'_id': {'$in': [doc['_id'] for doc in docs]}}, session=session)


async def _migrate_policy_pillars(pillars: AsyncCollection, policy_ids: list[ObjectId]) -> None:
    query = {'tgt_type': 'task', 'tgt_id': {'$in': policy_ids}}
    await pillars.update_many(
        {**query, 'is_secret': {'$ne': True}},
        [{'$set': {'tgt_type': 'policy', 'pillarenv': {'$concat': ['policy:', {'$toString': '$tgt_id'}]}}}],
    )

    settings = None
    async for doc in pillars.find({**query, 'is_secret': True}):
        if settings is None:
            settings = _PillarKeySettings()
        new_env = f'policy:{doc["tgt_id"]}'
        value = _policy_secret_value(doc, new_env, settings.pillars_kid, settings.wrapping_key)
        await pillars.update_one(
            {'_id': doc['_id'], 'tgt_type': 'task'},
            {'$set': {'tgt_type': 'policy', 'pillarenv': new_env, 'value': value}},
        )


async def split_tasks_and_policies(database: AsyncDatabase | None = None) -> str:
    db = get_mongo_db() if database is None else database
    tasks = db['tasks']
    minions = db['task_minions']
    statuses = db['task_statuses']

    unknown = await tasks.find_one({'task_type': {'$exists': True, '$nin': ['policy', 'classic']}}, {'task_type': 1})
    if unknown:
        msg = f'Cannot split task {unknown["_id"]}: unknown task_type {unknown["task_type"]!r}'
        raise MigrationError(msg)

    await _check_legacy_children(minions, 'status', ['blocked', 'unreachable'])
    await _check_legacy_children(statuses, 'type', ['wait_minions'])

    # Leave the parent in tasks until both sets of children have moved. It identifies remaining work on retry.
    while policy := await tasks.find_one({'task_type': 'policy'}, {'_id': 1}):
        children_query = {'task_id': policy['_id']}
        await _move_documents(minions, db['policy_minions'], children_query, children=True)
        await _move_documents(statuses, db['policy_statuses'], children_query, children=True)
        await _move_documents(tasks, db['policies'], policy, children=False)

    # Read the destination so a retry also covers policies moved by an earlier attempt.
    async with db['policies'].find({}, {'_id': 1}) as policies:
        while batch := await policies.to_list(length=BATCH_SIZE):
            policy_ids = [doc['_id'] for doc in batch]
            await _migrate_policy_pillars(db['pillars'], policy_ids)
            job_source_ids = [str(policy_id) for policy_id in policy_ids]
            for collection in (db['jobs'], db['job_returns']):
                for old, new in (('task', 'policy'), ('task_system', 'policy_system')):
                    await collection.update_many(
                        {'source.type': old, 'source.id': {'$in': job_source_ids}},
                        {'$set': {'source.type': new}},
                    )

    # Removing task_id would make the legacy unique index see (null, minion_inner_id) for every task.
    if 'task_minion_unique_index' in await minions.index_information():
        await minions.drop_index('task_minion_unique_index')

    for collection in (minions, statuses):
        await collection.update_many({'task_id': {'$exists': True}}, {'$rename': {'task_id': 'obj_id'}})

    await tasks.update_many({'task_type': 'classic'}, {'$unset': {'task_type': '', 'weight': '', 'requirements': ''}})
    return 'Split policies, minions, status history, pillars and job sources from classic tasks'


class Migration(BaseMigration):
    dependencies: ClassVar[list[str]] = ['saltbox_core.tasks.migrations.0004_rename_ttl_to_ttl_jobs']
    stages: ClassVar[list[BaseMigrationStage]] = [RunPythonMigrationStage(callback=split_tasks_and_policies)]
