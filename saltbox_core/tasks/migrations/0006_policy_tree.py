import logging
from typing import ClassVar, NamedTuple

from bson import ObjectId
from pymongo.asynchronous.database import AsyncDatabase

from saltbox_sdk.db.mongo.config import get_mongo_db
from saltbox_sdk.migrations.base_migration import BaseMigration
from saltbox_sdk.migrations.exceptions import MigrationError
from saltbox_sdk.migrations.stages.base import BaseMigrationStage, RunPythonMigrationStage
from saltbox_sdk.utilities.helpers import utc_now

logger = logging.getLogger(__name__)


class Link(NamedTuple):
    parent_id: ObjectId | None = None
    condition: str | None = None
    conflict: str | None = None


def _link(policy: dict, policies: dict[ObjectId, dict]) -> Link:
    if 'requirements' not in policy:
        return Link(policy.get('parent_id'), policy.get('condition'))
    requirements = policy['requirements']
    if not requirements:
        return Link()
    if len(requirements) > 1:
        return Link(conflict='multiple_parents')
    parent_id = requirements[0]['task_id']
    if parent_id == policy['_id']:
        return Link(conflict='self_reference')
    if parent_id not in policies:
        return Link(conflict='missing_parent')
    if policies[parent_id]['target_collection_id'] != policy['target_collection_id']:
        return Link(conflict='other_collection')
    condition = requirements[0]['result_type']
    if condition == 'only_failed':
        return Link(parent_id, 'any', 'only_failed')
    if condition not in ('any', 'only_success'):
        return Link(conflict='invalid_condition')
    return Link(parent_id, condition)


def _break_cycles(links: dict[ObjectId, Link]) -> None:
    visited: set[ObjectId] = set()
    for start in links:
        path: dict[ObjectId, int] = {}
        current: ObjectId | None = start
        while current is not None and current in links and current not in visited:
            if current in path:
                for member in list(path)[path[current] :]:
                    links[member] = Link(conflict='cycle')
                break
            path[current] = len(path)
            current = links[current].parent_id
        visited.update(path)


async def _stop_policy(db: AsyncDatabase, policy: dict, conflict: str | None) -> None:
    owner = {'obj_id': policy['_id']}
    statuses = db['policy_statuses']
    latest = await statuses.find(owner, sort=[('created', -1), ('_id', -1)], limit=1).to_list()
    status = latest[0] if latest else {}
    data: dict = {'reason': 'target_query_removed'}
    if conflict:
        data = {
            'reason': 'incompatible_dependencies',
            'conflict_type': conflict,
            'requirements': [{**item, 'task_id': str(item['task_id'])} for item in policy.get('requirements', [])],
        }
        if policy.get('target_query'):
            data['target_query_removed'] = True
    if status.get('data') != data:
        now = utc_now()
        await statuses.insert_one(
            {
                **owner,
                'created': now,
                'modified': now,
                'type': 'stopping' if status.get('type') in ('running', 'wait_minions', 'stopping') else 'stopped',
                'data': data,
            }
        )
    await db['policy_minions'].update_many({**owner, 'status': 'busy'}, {'$set': {'status': 'pending'}})


async def migrate_policy_tree(database: AsyncDatabase | None = None) -> str:
    db = get_mongo_db() if database is None else database
    if finished := await db['policy_statuses'].find_one({'type': 'finished'}, {'obj_id': 1}):
        msg = f'Unexpected finished status for policy {finished["obj_id"]}. Review policy history before retrying.'
        raise MigrationError(msg)

    collection = db['policies']
    projection = dict.fromkeys(
        ('_id', 'target_collection_id', 'requirements', 'parent_id', 'condition', 'target_query'), 1
    )
    policies = {p['_id']: p async for p in collection.find({}, projection)}
    links = {key: _link(policy, policies) for key, policy in policies.items()}
    _break_cycles(links)
    filtered = 0
    # Keep legacy edges until all links have been written. They identify cycles on retry.
    for key, link in links.items():
        policy = policies[key]
        if policy.get('target_query'):
            logger.warning('Removing non-empty target_query for policy %s', key)
            filtered += 1
        elif 'parent_id' in policy and 'condition' in policy:
            continue
        if link.conflict or policy.get('target_query'):
            await _stop_policy(db, policy, link.conflict)
        await collection.update_one(
            {'_id': key},
            {'$set': {'parent_id': link.parent_id, 'condition': link.condition}, '$unset': {'target_query': ''}},
        )
    # Only remove the original graph once every replacement has been written.
    await collection.update_many(
        {'$or': [{'requirements': {'$exists': True}}, {'target_query': {'$exists': True}}]},
        {'$unset': {'requirements': '', 'target_query': ''}},
    )
    return f'Migrated policy dependencies and removed {filtered} non-empty policy filters'


class Migration(BaseMigration):
    dependencies: ClassVar[list[str]] = ['saltbox_core.tasks.migrations.0005_split_tasks_and_policies']
    stages: ClassVar[list[BaseMigrationStage]] = [RunPythonMigrationStage(callback=migrate_policy_tree)]
