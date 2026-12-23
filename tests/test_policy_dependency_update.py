import pytest
import pytest_asyncio
from pymongo import AsyncMongoClient
from pymongo.errors import OperationFailure
from redis.exceptions import LockError

from saltbox_core.tasks.exceptions import IncompatiblePolicyDependenciesException, PolicyTreeLockException
from saltbox_core.tasks.schemas.base.base_task import RestartFailedBody
from saltbox_core.tasks.schemas.policy.policy import PolicyParentSchema, PolicyShortForUpdateSchema, PolicyUpdateSchema
from saltbox_core.tasks.tasks_watcher import TasksWatcher
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.repository_base import MongoUpdateOperator
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.utilities.helpers import utc_now

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def conflict(mocked_db, mocker):
    mocker.patch('saltbox_core.tasks.tasks_watcher.get_mongo_db', return_value=mocked_db)
    policy_service = TasksWatcher(mocker.MagicMock()).policy_service
    now = utc_now()
    policy = PolicyShortForUpdateSchema(
        _id=PyObjectId(),
        target_collection_id=PyObjectId(),
        status={'type': 'stopped', 'created': now, 'modified': now, 'data': {'reason': 'incompatible_dependencies'}},
    )
    mocker.patch.object(policy_service, 'get', return_value=policy)
    mocker.patch.object(policy_service, '_notify')
    mocker.patch.object(policy_service.repo, 'update', return_value=policy.id)
    mocker.patch.object(policy_service.task_minion_service, 'bulk_update')
    mocker.patch.object(policy_service.task_status_service, 'bulk_create')
    async with AsyncMongoClient(connect=False) as client:
        mocker.patch('saltbox_sdk.db.mongo.transaction._get_mongo_client', return_value=client)
        mocker.patch('saltbox_sdk.db.mongo.config._get_mongo_client', return_value=client)
        yield policy_service, policy


@pytest.mark.parametrize('action', ['run', 'restart_failed'])
async def test_conflict_forbids_all_runs(conflict, action):
    policy_service, policy = conflict
    with pytest.raises(IncompatiblePolicyDependenciesException) as error:
        if action == 'run':
            await policy_service.run(policy.id)
        else:
            await policy_service.restart_failed(policy.id, RestartFailedBody())
    assert error.value.status_code == 409
    policy_service.task_minion_service.bulk_update.assert_not_called()
    policy_service.repo.update.assert_not_called()


@pytest.mark.parametrize('status', ['stopping', 'stopped'])
async def test_only_confirmed_link_resolves(conflict, status):
    policy_service, policy = conflict
    policy.status.type = policy_service.status_code_type(status)
    await policy_service.update(policy.id, {'weight': 7})
    policy_service.task_status_service.bulk_create.assert_not_called()
    await policy_service.update(policy.id, {'parent_id': None, 'condition': None})
    kwargs = policy_service.task_status_service.bulk_create.await_args.kwargs
    assert (
        kwargs['session'] is not None and kwargs['session'] is policy_service.repo.update.await_args.kwargs['session']
    )
    (event,) = kwargs['data']
    assert event.type == status and event.data == {'reason': 'dependencies_resolved'}


async def test_stop_uses_current_reason(conflict):
    policy_service, policy = conflict
    policy.status.type = policy_service.status_code_type.stopping
    policy.status.data = {'reason': 'dependencies_resolved'}
    await policy_service.update(
        policy.id, {'status': 'stopped', 'status_data': {'reason': 'incompatible_dependencies'}}
    )
    (event,) = policy_service.task_status_service.bulk_create.await_args.kwargs['data']
    assert event.type == 'stopped' and event.data == policy.status.data


async def test_rejects_cycle_and_missing_parent(conflict, mocker):
    policy_service, policy = conflict
    parent = PolicyParentSchema(_id=PyObjectId(), target_collection_id=policy.target_collection_id, parent_id=policy.id)
    mocker.patch.object(policy_service, 'get_list', return_value=[parent])
    for key in (policy.id, PyObjectId(), parent.id):
        with pytest.raises(SaltBoxValidationException):
            await policy_service.update(policy.id, {'parent_id': key, 'condition': 'any'})
    policy_service.repo.update.assert_not_called()


@pytest.mark.parametrize('bulk', [False, True])
async def test_conflicting_moves_are_serialized_before_reading_tree(conflict, mocker, bulk):
    policy_service, policy = conflict
    lock = mocker.MagicMock()
    policy_service.rdb.lock.return_value = lock
    parent = PolicyParentSchema(_id=PyObjectId(), target_collection_id=policy.target_collection_id)

    async def read_tree(**kwargs):
        lock.__aenter__.assert_awaited_once()
        lock.__aexit__.assert_not_called()
        if kwargs['projection_model'] is PolicyShortForUpdateSchema:
            return [policy]
        return [parent]

    mocker.patch.object(policy_service, 'get_list', side_effect=read_tree)
    if bulk:
        write = mocker.patch.object(policy_service.repo, 'bulk_update', return_value=[policy.id])
        await policy_service.bulk_update({'_id': policy.id}, {'parent_id': parent.id, 'condition': 'any'})
    else:
        write = policy_service.repo.update
        await policy_service.update(policy.id, PolicyUpdateSchema(parent_id=parent.id, condition='any'))
    assert str(policy.target_collection_id) in policy_service.rdb.lock.call_args.args[0]
    lock.__aexit__.assert_awaited_once()
    write.assert_awaited_once()
    assert not write.await_args.kwargs['session'].in_transaction


async def test_no_partial_update_on_failed_save(conflict):
    policy_service, policy = conflict
    policy_service.repo.update.side_effect = RuntimeError('write failed')
    with pytest.raises(RuntimeError, match='write failed'):
        await policy_service.update(policy.id, {'parent_id': None, 'condition': None})
    policy_service.task_status_service.bulk_create.assert_not_called()


async def test_filter_removal_allows_manual_run(conflict):
    policy_service, policy = conflict
    policy.status.data = {'reason': 'target_query_removed'}
    assert await policy_service.run(policy.id)
    (event,) = policy_service.task_status_service.bulk_create.await_args.kwargs['data']
    assert event.type == 'running'


@pytest.mark.parametrize(
    ('status', 'count', 'expected'),
    [('stopping', 1, None), ('running', 0, None), ('running', 2, 2), ('stopped', 0, 0)],
)
async def test_restart_failed_reports_only_applied_changes(conflict, status, count, expected):
    policy_service, policy = conflict
    policy.status.type = policy_service.status_code_type(status)
    policy.status.data = {}
    policy_service.task_minion_service.bulk_update.return_value = [PyObjectId() for _ in range(count)]
    assert await policy_service.restart_failed(policy.id, RestartFailedBody()) == expected


async def test_stop_retries_after_concurrent_dependency_edit(conflict):
    policy_service, policy = conflict
    policy.status.type = policy_service.status_code_type.stopping
    resolved = policy.model_copy(deep=True)
    resolved.status.data = {'reason': 'dependencies_resolved'}
    policy_service.get.side_effect = [policy, resolved]
    policy_service.repo.update.side_effect = [
        OperationFailure('retry', details={'errorLabels': ['TransientTransactionError']}),
        policy.id,
    ]
    await policy_service.update(policy.id, {'status': 'stopped', 'status_data': policy.status.data})
    assert policy_service.get.await_count == 2
    policy_service.task_status_service.bulk_create.assert_awaited_once()
    (event,) = policy_service.task_status_service.bulk_create.await_args.kwargs['data']
    assert event.data == resolved.status.data and event.type == 'stopped'


@pytest.mark.parametrize(('previous', 'target'), [('wait_minions', 'running'), ('running', 'wait_minions')])
async def test_stale_transition_has_no_side_effects(conflict, mocker, previous, target):
    policy_service, policy = conflict
    jobs = mocker.patch.object(policy_service.job_service, 'get_list')
    policy.status.type = policy_service.status_code_type.stopping
    await policy_service.update(
        policy.id,
        {'status': policy_service.status_code_type(target), 'ttl_jobs': 60},
        expected_status=policy_service.status_code_type(previous),
    )
    jobs.assert_not_awaited()
    policy_service.repo.update.assert_not_awaited()
    policy_service.task_status_service.bulk_create.assert_not_awaited()
    policy_service._notify.assert_not_awaited()


async def test_delayed_run_does_not_override_stop(conflict):
    policy_service, policy = conflict
    policy.status.data = {}
    stopping = policy.model_copy(deep=True)
    stopping.status.type = policy_service.status_code_type.stopping
    policy_service.get.side_effect = [policy, stopping]
    assert not await policy_service.run(policy.id)
    policy_service.repo.update.assert_not_awaited()
    policy_service.task_status_service.bulk_create.assert_not_awaited()
    policy_service._notify.assert_not_awaited()


async def test_retry_checks_expected_status_again(conflict):
    policy_service, policy = conflict
    policy.status.type = policy_service.status_code_type.wait_minions
    stopping = policy.model_copy(deep=True)
    stopping.status.type = policy_service.status_code_type.stopping
    policy_service.get.side_effect = [policy, stopping]
    policy_service.repo.update.side_effect = [
        OperationFailure('retry', details={'errorLabels': ['TransientTransactionError']})
    ]
    await policy_service.update(policy.id, {'status': 'running'}, expected_status=policy.status.type)
    assert policy_service.get.await_count == 2
    policy_service.repo.update.assert_awaited_once()
    policy_service.task_status_service.bulk_create.assert_not_awaited()


async def test_parent_assignment_rejected_in_open_transaction_only(conflict):
    policy_service, policy = conflict
    async with get_mongo_session_with_transaction() as session:
        with pytest.raises(SaltBoxValidationException):
            await policy_service.update(policy.id, {'parent_id': PyObjectId(), 'condition': 'any'}, session=session)
        policy_service.repo.update.assert_not_awaited()
        policy_service.get.assert_not_awaited()
        await policy_service.update(policy.id, {'weight': 7}, session=session)
        await policy_service.update(policy.id, {'parent_id': None, 'condition': None}, session=session)
        await policy_service.update(policy.id, {'status': 'stopping'}, session=session)
    assert policy_service.repo.update.await_count == 3
    policy_service.rdb.lock.assert_not_called()


async def test_policy_upsert_only_rejects_dependency_changes(conflict):
    policy_service, policy = conflict
    for data in ({'parent_id': PyObjectId()}, {'condition': 'any'}, {'parent_id': None, 'condition': None}):
        with pytest.raises(SaltBoxValidationException):
            await policy_service.update_or_create({'_id': policy.id}, data)
    policy_service.repo.update.assert_not_awaited()
    assert await policy_service.update_or_create({'_id': policy.id}, {'weight': 7}) == policy.id
    assert policy_service.repo.update.await_args.kwargs['upsert']
    policy_service.rdb.lock.assert_not_called()


async def test_lock_failure_prevents_assignment(conflict):
    policy_service, policy = conflict
    policy_service.rdb.lock.return_value.__aenter__.side_effect = LockError('busy')
    with pytest.raises(PolicyTreeLockException) as error:
        await policy_service.update(policy.id, {'parent_id': PyObjectId(), 'condition': 'any'})
    assert error.value.status_code == 503
    assert isinstance(error.value.__cause__, LockError)
    policy_service.repo.update.assert_not_awaited()


@pytest.mark.parametrize('method', ['update', 'bulk_update', 'update_or_create'])
async def test_rename_cannot_bypass_parent_validation(conflict, method):
    policy_service, policy = conflict
    with pytest.raises(SaltBoxValidationException):
        await getattr(policy_service, method)(
            {'_id': policy.id}, {'target_collection_id': 'parent_id'}, operator=MongoUpdateOperator.rename
        )
    policy_service.repo.update.assert_not_awaited()


async def test_parent_lock_covers_transaction_retry(conflict, mocker):
    policy_service, policy = conflict
    parent = PolicyParentSchema(_id=PyObjectId(), target_collection_id=policy.target_collection_id)
    lock = policy_service.rdb.lock.return_value
    read = mocker.patch.object(policy_service, 'get_list', return_value=[parent])
    policy_service.repo.update.side_effect = [
        OperationFailure('retry', details={'errorLabels': ['TransientTransactionError']}),
        policy.id,
    ]

    await policy_service.update(policy.id, {'parent_id': parent.id, 'condition': 'any'})

    assert read.await_count == 2
    lock.__aenter__.assert_awaited_once()
    lock.__aexit__.assert_awaited_once()
