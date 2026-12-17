from importlib import import_module

import pytest
from bson import ObjectId

from saltbox_sdk.utilities.helpers import utc_now


@pytest.mark.asyncio
async def test_policy_tree_migration(mocked_db):
    migrate = import_module('saltbox_core.tasks.migrations.0006_policy_tree').migrate_policy_tree
    db = mocked_db.db
    ids = [ObjectId() for _ in range(12)]
    collection = ObjectId()
    for i, parents in enumerate([[], [0], [1], [1, 2], [4], [6], [5], [5], [11], [10], []]):
        db.policies.insert_one(
            {
                '_id': ids[i],
                'target_collection_id': collection if i != 10 else ObjectId(),
                'target_query': {'private': 'secret'} if i == 2 else {},
                'requirements': [
                    {'task_id': ids[p], 'result_type': 'only_failed' if i == 2 else 'only_success'} for p in parents
                ],
            }
        )
    db.policy_statuses.insert_one({'obj_id': ids[2], 'type': 'running', 'created': utc_now()})
    db.policy_minions.insert_one({'obj_id': ids[2], 'status': 'busy'})
    db.policy_minions.insert_one({'obj_id': ids[2], 'status': 'in_work'})
    new_id = db.policies.insert_one(
        {'target_collection_id': collection, 'parent_id': ids[0], 'condition': 'any'}
    ).inserted_id
    await migrate(mocked_db)
    await migrate(mocked_db)
    for i, parent in enumerate([None, 0, 1, None, None, None, None, 5, None, None, None]):
        policy = db.policies.find_one({'_id': ids[i]})
        assert 'target_query' not in policy and 'requirements' not in policy
        assert policy['parent_id'] == (ids[parent] if parent is not None else None)
        assert policy['condition'] == (None if parent is None else 'any' if i == 2 else 'only_success')
    assert db.policies.find_one({'_id': new_id})['parent_id'] == ids[0]
    assert db.policy_statuses.count_documents({}) == 8
    for i, conflict in {
        2: 'only_failed',
        3: 'multiple_parents',
        4: 'self_reference',
        5: 'cycle',
        6: 'cycle',
        8: 'missing_parent',
        9: 'other_collection',
    }.items():
        status = db.policy_statuses.find_one({'obj_id': ids[i], 'data.reason': 'incompatible_dependencies'})
        assert status['data']['conflict_type'] == conflict
        assert status['type'] == ('stopping' if i == 2 else 'stopped')
        assert status['data'].get('target_query_removed', False) == (i == 2)
        if i == 2:
            assert status['data']['requirements'] == [{'task_id': str(ids[1]), 'result_type': 'only_failed'}]
    assert {c['status'] for c in db.policy_minions.find()} == {'pending', 'in_work'}


@pytest.mark.asyncio
@pytest.mark.parametrize('initial', ['running', 'wait_minions', 'stopping', 'created', 'stopped'])
async def test_remove_filter_stops_without_blocking(mocked_db, initial):
    migrate = import_module('saltbox_core.tasks.migrations.0006_policy_tree').migrate_policy_tree
    db = mocked_db.db
    pid = db.policies.insert_one({'target_query': {'secret': 'value'}}).inserted_id
    db.tasks.insert_one({'target_query': {'os': 'Linux'}})
    db.policy_statuses.insert_one({'obj_id': pid, 'type': initial, 'created': utc_now()})
    await migrate(mocked_db)
    await migrate(mocked_db)
    assert 'target_query' not in db.policies.find_one()
    assert db.tasks.find_one()['target_query'] == {'os': 'Linux'}
    assert db.policy_statuses.count_documents({}) == 2
    event = db.policy_statuses.find_one({'data.reason': 'target_query_removed'})
    assert event['type'] == ('stopped' if initial in ('created', 'stopped') else 'stopping')
    assert event['data'] == {'reason': 'target_query_removed'}


@pytest.mark.asyncio
async def test_interrupt_mid_cycle(mocked_db, mocker):
    migrate = import_module('saltbox_core.tasks.migrations.0006_policy_tree').migrate_policy_tree
    db = mocked_db.db
    a, b, scope = ObjectId(), ObjectId(), ObjectId()
    for key, parent in [(a, b), (b, a)]:
        db.policies.insert_one(
            {'_id': key, 'target_collection_id': scope, 'requirements': [{'task_id': parent, 'result_type': 'any'}]}
        )
    collection = mocked_db['policies']
    original = collection.update_one

    async def fail_after_first(*args, **kwargs):
        await original(*args, **kwargs)
        raise RuntimeError('interrupted')

    patch = mocker.patch.object(collection, 'update_one', side_effect=fail_after_first)
    with pytest.raises(RuntimeError, match='interrupted'):
        await migrate(mocked_db)
    mocker.stop(patch)
    await migrate(mocked_db)
    assert db.policy_statuses.count_documents({'data.conflict_type': 'cycle'}) == 2
    assert all(p['parent_id'] is None and p['condition'] is None for p in db.policies.find())


@pytest.mark.asyncio
async def test_unexpected_history_aborts_before_writing(mocked_db):
    from saltbox_sdk.migrations.exceptions import MigrationError

    migrate = import_module('saltbox_core.tasks.migrations.0006_policy_tree').migrate_policy_tree
    db = mocked_db.db
    pid = db.policies.insert_one({'target_query': {'a': 1}}).inserted_id
    db.policy_statuses.insert_one({'obj_id': pid, 'type': 'finished'})
    with pytest.raises(MigrationError, match='finished'):
        await migrate(mocked_db)
    assert db.policies.find_one()['target_query'] == {'a': 1}


@pytest.mark.asyncio
async def test_migration_handles_empty_database_and_mixed_filter(mocked_db):
    migrate = import_module('saltbox_core.tasks.migrations.0006_policy_tree').migrate_policy_tree
    await migrate(mocked_db)
    db = mocked_db.db
    db.policies.insert_one({'target_query': {'active': True}, 'parent_id': None, 'condition': None, 'requirements': []})
    await migrate(mocked_db)
    assert db.policy_statuses.count_documents({'data.reason': 'target_query_removed'}) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('target_query', [{}, None])
async def test_mixed_document_removes_empty_filter_without_changing_dependencies(mocked_db, target_query):
    migrate = import_module('saltbox_core.tasks.migrations.0006_policy_tree').migrate_policy_tree
    db = mocked_db.db
    parent = db.policies.insert_one({'parent_id': None, 'condition': None}).inserted_id
    child = {'_id': ObjectId(), 'parent_id': parent, 'condition': 'only_success'}
    db.policies.insert_one({**child, 'target_query': target_query})

    for _ in range(2):
        await migrate(mocked_db)
        assert db.policies.find_one({'_id': child['_id']}) == child
        assert db.policy_statuses.count_documents({}) == 0
