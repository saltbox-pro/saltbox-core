from datetime import UTC, datetime

import pytest

from saltbox_core.config import SETTINGS
from saltbox_core.jobs.exceptions import JobCreateException
from saltbox_core.jobs.repositories.job_repository import JobRepository
from saltbox_core.jobs.schemas.job_schemas import AUTO_GRAINS_REQUEST_SOURCE, AUTO_PILLAR_REFRESH_SOURCE
from saltbox_core.jobs.services.job_services import JobService
from saltbox_core.minion_collections.repositories.collection import CollectionRepository
from saltbox_core.minion_collections.repositories.extra_data import ExtraDataRepository
from saltbox_core.minion_collections.repositories.extra_data_category import ExtraDataCategoryRepository
from saltbox_core.minion_collections.repositories.minion import MinionRepository
from saltbox_core.minion_collections.schemas.minion import GrainsSchema, MinionCreateSchema
from saltbox_core.minion_collections.services.minion import get_minion_service
from saltbox_core.salt.exceptions import StopProcessing
from saltbox_core.salt.handlers.job_error import JobErrorHandler
from saltbox_core.salt.handlers.job_return_handler import JobReturnMessageHandler
from saltbox_core.salt.handlers.minion_started_handler import MinionStartedMessageHandler
from saltbox_core.salt.handlers.new_job_handler import JobNewMessageHandler
from saltbox_core.salt.handlers.presence_handler import PresenceMessageHandler

pytestmark = pytest.mark.asyncio
STAMP = datetime(2026, 1, 2, 3, 4, 5, 123456)


@pytest.fixture
def minion_service(mocked_db):
    category_repo = ExtraDataCategoryRepository(mocked_db)
    extra_data_repo = ExtraDataRepository(mocked_db, extra_data_category_repository=category_repo)

    return get_minion_service(
        MinionRepository(
            mocked_db, extra_data_repository=extra_data_repo, collection_repository=CollectionRepository(mocked_db)
        )
    )


async def _create_minion(minion_service, minion_id, master='salt', last_activity=None, grains_id=None):
    await minion_service.create(
        MinionCreateSchema(
            minion_id=minion_id, master=master, grains=GrainsSchema(id=grains_id), last_activity=last_activity
        )
    )


async def test_create_missing(minion_service):
    last_activity = datetime(2026, 11, 1, tzinfo=UTC)
    await _create_minion(minion_service, 'active', last_activity=last_activity, grains_id='active')
    await _create_minion(minion_service, 'active-without-grains', last_activity=last_activity)
    await _create_minion(minion_service, 'never-active-with-grains', grains_id='never-active-with-grains')
    await _create_minion(minion_service, 'never-active')
    await _create_minion(minion_service, 'new', master='other')

    created_ids, existing_ids_needing_grains = await minion_service.create_missing(
        master_id='salt',
        minion_ids=['active', 'active-without-grains', 'never-active-with-grains', 'never-active', 'new', 'new'],
    )

    assert created_ids == ['new']
    assert sorted(existing_ids_needing_grains) == ['active-without-grains', 'never-active', 'never-active-with-grains']
    created = await minion_service.repo.collection.find_one({'minion_id': 'new', 'master': 'salt'})
    assert created['last_activity'] is None
    assert await minion_service.repo.count({}) == 6


@pytest.fixture
def services(mocker):
    minion_service = mocker.MagicMock()
    minion_service.create_missing = mocker.AsyncMock(return_value=(['new'], ['never-active']))
    job_service = mocker.MagicMock()
    job_service.create = mocker.AsyncMock()
    job_service.get_minion_ids_with_active_jobs = mocker.AsyncMock(return_value=set())

    return minion_service, job_service


def _match(handler, tag):
    return handler.tag_patterns[0].match(tag)


async def test_presence_creates_minions_and_requests_grains(services):
    minion_service, job_service = services
    handler = PresenceMessageHandler(redis_client=None, minion_service=minion_service, job_service=job_service)

    await handler._create_missing_minions(
        match=_match(handler, 'salt/presence/present'),
        master_id='salt',
        data={'present': ['new', 'never-active'], '_stamp': '2026-01-02T03:04:05.123456'},
    )

    minion_service.create_missing.assert_awaited_once_with(
        master_id='salt', minion_ids=['new', 'never-active'], stamp=datetime(2026, 1, 2, 3, 4, 5, 123456)
    )
    job = job_service.create.await_args.kwargs['data']
    assert (job.tgt, job.tgt_type, job.salt_master, job.fun) == (
        ['new', 'never-active'],
        'list',
        'salt',
        'grains.items',
    )
    assert job.source == AUTO_GRAINS_REQUEST_SOURCE
    assert job.ttl == SETTINGS.auto_grains_request_ttl


async def test_minions_with_active_auto_grains_request_are_skipped(services):
    minion_service, job_service = services
    job_service.get_minion_ids_with_active_jobs.return_value = {'never-active'}
    handler = PresenceMessageHandler(redis_client=None, minion_service=minion_service, job_service=job_service)
    match = _match(handler, 'salt/presence/present')

    await handler._create_missing_minions(
        match=match, master_id='salt', data={'present': ['new', 'never-active'], '_stamp': STAMP.isoformat()}
    )

    job_service.get_minion_ids_with_active_jobs.assert_awaited_once_with(
        master_id='salt', minion_ids=['new', 'never-active'], source=AUTO_GRAINS_REQUEST_SOURCE
    )
    assert job_service.create.await_args.kwargs['data'].tgt == ['new']

    job_service.create.reset_mock()
    job_service.get_minion_ids_with_active_jobs.return_value = {'new', 'never-active'}

    await handler._create_missing_minions(
        match=match, master_id='salt', data={'present': ['new', 'never-active'], '_stamp': STAMP.isoformat()}
    )

    job_service.create.assert_not_awaited()


async def test_minion_start_always_requests_grains_and_refreshes_pillar(services):
    minion_service, job_service = services
    job_service.get_minion_ids_with_active_jobs.return_value = {'m1'}
    handler = MinionStartedMessageHandler(redis_client=None, minion_service=minion_service, job_service=job_service)
    match = _match(handler, 'salt/minion/m1/start')

    with pytest.raises(StopProcessing):
        await handler.process(match=match, master_id='salt', data={})

    jobs = []
    for call in job_service.create.await_args_list:
        job = call.kwargs['data']
        jobs.append((job.tgt, job.tgt_type, job.fun, job.kwarg, job.source, job.ttl))
    assert jobs == [
        ('m1', 'glob', 'grains.items', None, AUTO_GRAINS_REQUEST_SOURCE, SETTINGS.auto_grains_request_ttl),
        (
            'm1',
            'glob',
            'saltutil.refresh_pillar',
            {'wait': True},
            AUTO_PILLAR_REFRESH_SOURCE,
            SETTINGS.auto_pillar_refresh_ttl,
        ),
    ]
    job_service.get_minion_ids_with_active_jobs.assert_not_awaited()


async def test_get_minion_ids_with_active_jobs(mocked_db, mocker):
    job_service = JobService(
        rdb=mocker.MagicMock(),
        job_repository=JobRepository(mocked_db),
        task_template_service=mocker.MagicMock(),
        job_return_service=mocker.MagicMock(),
        master_service=mocker.MagicMock(),
    )
    jobs = mocked_db['jobs'].collection
    auto_source = AUTO_GRAINS_REQUEST_SOURCE.model_dump()
    jobs.insert_many(
        [
            {'salt_master': 'salt', 'source': auto_source, 'status': 'starting', 'tgt': ['m1', 'other']},
            {'salt_master': 'salt', 'source': auto_source, 'status': 'running', 'tgt': 'm2'},
            {'salt_master': 'salt', 'source': auto_source, 'status': 'finished', 'tgt': ['m3']},
            {'salt_master': 'salt', 'source': {'type': 'system', 'id': None}, 'status': 'running', 'tgt': ['m4']},
            {'salt_master': 'other', 'source': auto_source, 'status': 'running', 'tgt': ['m5']},
        ]
    )

    requested_ids = await job_service.get_minion_ids_with_active_jobs(
        master_id='salt', minion_ids=['m1', 'm2', 'm3', 'm4', 'm5'], source=AUTO_GRAINS_REQUEST_SOURCE
    )

    assert requested_ids == {'m1', 'm2'}


@pytest.mark.parametrize(
    'tag', ['salt/job/20261102120000000000/ret/new', 'salt/job/20261102120000000000/new', 'salt/presence/present']
)
async def test_missing_stamp_cannot_recreate_deleted_minion(services, tag):
    minions, jobs = services
    if tag.endswith('/present'):
        handler = PresenceMessageHandler(redis_client=None, minion_service=minions, job_service=jobs)
    elif '/ret/' in tag:
        handler = _job_return_handler(minions, jobs)
    else:
        handler = JobNewMessageHandler(
            redis_client=None, minion_service=minions, job_service=jobs, job_return_service=None
        )
    await handler._create_missing_minions(
        match=_match(handler, tag),
        master_id='salt',
        data={'fun': 'grains.items', 'present': ['new'], 'minions': ['new']},
    )
    minions.create_missing.assert_not_awaited()
    jobs.create.assert_not_awaited()


async def test_job_return_creates_minion(services):
    minion_service, job_service = services
    handler = JobReturnMessageHandler(
        redis_client=None,
        minion_service=minion_service,
        job_service=job_service,
        job_return_service=None,
        broker=None,
    )
    match = _match(handler, 'salt/job/20261102120000000000/ret/new')

    await handler._create_missing_minions(
        match=match, master_id='salt', data={'fun': 'test.ping', '_stamp': STAMP.isoformat()}
    )

    minion_service.create_missing.assert_awaited_once_with(master_id='salt', minion_ids=['new'], stamp=STAMP)
    job_service.create.assert_awaited_once()


async def test_new_grains_job_does_not_request_grains(services):
    minion_service, job_service = services
    handler = JobNewMessageHandler(
        redis_client=None, minion_service=minion_service, job_service=job_service, job_return_service=None
    )
    match = _match(handler, 'salt/job/20261102120000000000/new')

    await handler._create_missing_minions(
        match=match, master_id='salt', data={'fun': 'grains.items', 'minions': ['new'], '_stamp': STAMP.isoformat()}
    )

    minion_service.create_missing.assert_awaited_once_with(master_id='salt', minion_ids=['new'], stamp=STAMP)
    job_service.create.assert_not_awaited()


async def test_grains_return_does_not_request_grains(services):
    minion_service, job_service = services
    handler = JobReturnMessageHandler(
        redis_client=None, minion_service=minion_service, job_service=job_service, job_return_service=None, broker=None
    )
    match = _match(handler, 'salt/job/20261102120000000000/ret/new')

    await handler._create_missing_minions(
        match=match, master_id='salt', data={'fun': 'grains.items', '_stamp': STAMP.isoformat()}
    )

    minion_service.create_missing.assert_awaited_once_with(master_id='salt', minion_ids=['new'], stamp=STAMP)
    job_service.create.assert_not_awaited()


async def test_handler_without_minions_does_nothing(services):
    minion_service, job_service = services
    handler = JobErrorHandler(redis_client=None, minion_service=minion_service, job_service=job_service)

    await handler._create_missing_minions(
        match=_match(handler, 'saltbox/job/20261102120000000000/error'), master_id='salt', data={}
    )

    minion_service.create_missing.assert_not_awaited()
    job_service.create.assert_not_awaited()


async def test_grains_request_failure_does_not_break_processing(services):
    minion_service, job_service = services
    job_service.create.side_effect = JobCreateException('Master not found')
    handler = PresenceMessageHandler(redis_client=None, minion_service=minion_service, job_service=job_service)

    await handler._create_missing_minions(
        match=_match(handler, 'salt/presence/present'),
        master_id='salt',
        data={'present': ['new'], '_stamp': STAMP.isoformat()},
    )

    minion_service.create_missing.assert_awaited_once()


def _job_return_handler(minion_service, job_service):
    return JobReturnMessageHandler(
        redis_client=None, minion_service=minion_service, job_service=job_service, job_return_service=None, broker=None
    )


PILLAR_ERROR_RETURN = [
    'Pillar failed to render with the following messages:',
    'Failed to load ext_pillar core_pillar: Timeout while waiting for pillar data response from Core',
]


async def test_pillar_render_error_refreshes_pillar(services):
    minion_service, job_service = services
    handler = _job_return_handler(minion_service, job_service)

    await handler._refresh_broken_pillar(master_id='salt', mid='m1', return_data=PILLAR_ERROR_RETURN)

    job_service.get_minion_ids_with_active_jobs.assert_awaited_once_with(
        master_id='salt', minion_ids=['m1'], source=AUTO_PILLAR_REFRESH_SOURCE
    )
    job = job_service.create.await_args.kwargs['data']
    assert (job.tgt, job.tgt_type, job.fun, job.kwarg, job.source, job.ttl) == (
        'm1',
        'glob',
        'saltutil.refresh_pillar',
        {'wait': True},
        AUTO_PILLAR_REFRESH_SOURCE,
        SETTINGS.auto_pillar_refresh_ttl,
    )


async def test_pillar_refresh_is_not_duplicated(services):
    minion_service, job_service = services
    job_service.get_minion_ids_with_active_jobs.return_value = {'m1'}
    handler = _job_return_handler(minion_service, job_service)

    await handler._refresh_broken_pillar(master_id='salt', mid='m1', return_data=PILLAR_ERROR_RETURN)

    job_service.create.assert_not_awaited()


@pytest.mark.parametrize('return_data', [True, {'result': False}, [], ['Some other error'], 'Pillar failed to render'])
async def test_other_returns_do_not_refresh_pillar(services, return_data):
    minion_service, job_service = services
    handler = _job_return_handler(minion_service, job_service)

    await handler._refresh_broken_pillar(master_id='salt', mid='m1', return_data=return_data)

    job_service.get_minion_ids_with_active_jobs.assert_not_awaited()
    job_service.create.assert_not_awaited()


@pytest.mark.parametrize(
    ('status', 'result'), [('failed', 'not found'), ('failed', {'error': 'failed'}), ('success', 'not a map')]
)
async def test_grains_error_is_still_presence(services, mocker, status, result):
    from types import SimpleNamespace

    minions, jobs = services
    minions.process_grains = mocker.AsyncMock()
    minions.process_presence = mocker.AsyncMock()
    jobs.update_status = mocker.AsyncMock()
    handler = _job_return_handler(minions, jobs)
    stamp = datetime(2026, 1, 1, tzinfo=UTC)
    reply = SimpleNamespace(
        salt_master='salt', minion_id='m', stamp=stamp, data=result, source=None, fun='grains.items', status=status
    )
    mocker.patch.object(handler, '_update_job_return', return_value=(True, reply))
    with pytest.raises(StopProcessing):
        await handler.process(
            _match(handler, 'salt/job/20260101000000000001/ret/m'),
            'salt',
            {'stamp': stamp, 'return': result, 'fun': 'grains.items', 'status': status},
            SimpleNamespace(source=None),
        )
    minions.process_grains.assert_not_awaited()
    minions.process_presence.assert_awaited_once_with('salt', ['m'], stamp=stamp, response=True)


@pytest.mark.parametrize(('stamped', 'retcode'), [(True, 0), (False, 0), (True, 1)])
async def test_grains_redelivery_uses_the_current_payload_status_and_time(services, mocker, stamped, retcode):
    from types import SimpleNamespace

    minions, jobs = services
    minions.process_grains = mocker.AsyncMock()
    minions.process_presence = mocker.AsyncMock()
    jobs.update_status = mocker.AsyncMock()
    handler = _job_return_handler(minions, jobs)
    stamp = datetime(2026, 1, 2, tzinfo=UTC)
    original = SimpleNamespace(
        salt_master='salt',
        minion_id='m',
        stamp=None if stamped and not retcode else stamp,
        data={'os': 'archived'},
        source=None,
        fun='grains.items',
        status='success',
    )
    mocker.patch.object(handler, 'can_process_metrics', return_value=False)
    mocker.patch.object(handler, 'get_job', return_value=SimpleNamespace(source=None))
    mocker.patch.object(handler, '_update_job_return', return_value=(False, original))
    with pytest.raises(StopProcessing):
        await handler.handle(
            'salt',
            'salt/job/20260101000000000001/ret/m',
            {
                'fun': 'grains.items',
                'return': {'os': 'current'},
                'retcode': retcode,
                '_stamp': stamp.isoformat() if stamped else None,
            },
        )
    if stamped and not retcode:
        minions.process_grains.assert_awaited_once_with('salt', 'm', {'os': 'current'}, stamp=stamp)
    else:
        minions.process_grains.assert_not_awaited()


@pytest.mark.parametrize('metadata', [{}, {'_stamp': None}, {'_stamp': 'invalid'}])
async def test_return_without_event_time_keeps_result_without_marking_presence(services, mocker, metadata):
    from types import SimpleNamespace

    minions, jobs = services
    minions.process_presence = mocker.AsyncMock()
    jobs.update_status = mocker.AsyncMock()
    handler = _job_return_handler(minions, jobs)
    mocker.patch.object(handler, 'can_process_metrics', return_value=True)
    metrics = mocker.patch.object(handler, 'process_metrics')
    mocker.patch.object(handler, 'get_job', return_value=SimpleNamespace(source=None))
    save = mocker.patch.object(handler, '_update_job_return', return_value=(True, mocker.Mock()))
    processed = mocker.patch.object(handler, '_process_return')
    with pytest.raises(StopProcessing):
        await handler.handle(
            'salt',
            'salt/job/20260101000000000001/ret/m',
            {'fun': 'test.ping', 'return': True, 'retcode': 0, **metadata},
        )
    save.assert_awaited_once()
    assert save.await_args.kwargs['data']['stamp'] is None
    processed.assert_awaited_once()
    minions.create_missing.assert_not_awaited()
    minions.process_presence.assert_not_awaited()
    metrics.assert_not_awaited()


async def test_presence_failure_preserves_job_return(services, mocker):
    from types import SimpleNamespace

    minions, jobs = services
    handler = _job_return_handler(minions, jobs)
    minions.process_presence = mocker.AsyncMock(side_effect=RuntimeError('presence write failed'))
    jobs.update_status = mocker.AsyncMock()
    update = mocker.patch.object(handler, '_update_job_return', return_value=(True, mocker.Mock()))
    processed = mocker.patch.object(handler, '_process_return')
    with pytest.raises(StopProcessing):
        await handler.process(
            _match(handler, 'salt/job/20260101000000000001/ret/m'),
            'salt',
            {'stamp': datetime.now(UTC), 'return': True},
            SimpleNamespace(source=None),
        )
    update.assert_awaited_once()
    jobs.update_status.assert_awaited_once()
    processed.assert_awaited_once()
    minions.process_presence.assert_awaited_once()


async def test_bad_future_clock_cannot_block_corrected_registration(minion_service):
    await minion_service.repo.collection.database['master'].insert_one({'master_id': 'salt', 'status': 'accepted'})
    await minion_service.create_missing('salt', ['new'], stamp=datetime(2099, 1, 1, tzinfo=UTC))
    record = await minion_service.repo.collection.find_one({'minion_id': 'new'})
    assert record['presence_registration'] == record['created']


async def test_old_salt_event_cannot_request_grains_or_register_new_clients(minion_service, mocked_db):
    registered = datetime(2026, 1, 2, tzinfo=UTC)
    old = datetime(2026, 1, 1, tzinfo=UTC)
    await mocked_db['master'].insert_one({'master_id': 'salt', 'status': 'accepted', 'created': old})
    await mocked_db['master'].insert_one({'master_id': 'recreated', 'status': 'accepted', 'created': registered})
    await mocked_db['minions'].insert_one({'master': 'salt', 'minion_id': 'm', 'created': registered})
    assert await minion_service.create_missing('salt', ['m'], stamp=old) == ([], [])
    assert await minion_service.create_missing('recreated', ['m'], stamp=old) == ([], [])
    assert not await mocked_db['minions'].find_one({'master': 'recreated'})
    assert await minion_service.create_missing('salt', ['m'], stamp=registered) == ([], ['m'])


async def test_delayed_event_does_not_restore_deleted_registration(minion_service, mocked_db, mocker):
    from saltbox_core.monitoring.presence_repository import SignalRepository

    boundary = datetime(2026, 1, 2, tzinfo=UTC)
    for master in ('salt', 'elsewhere'):
        await mocked_db['master'].insert_one({'master_id': master, 'status': 'accepted'})
    mocker.patch('saltbox_core.monitoring.presence_repository.utc_now', return_value=boundary)
    archive = SignalRepository(mocked_db)
    await archive.remember_removal([('salt', 'removed')], None)
    assert await minion_service.create_missing('salt', ['removed', 'other'], stamp=boundary) == (['other'], [])
    assert await minion_service.create_missing('elsewhere', ['removed'], stamp=boundary) == (['removed'], [])
    later = datetime(2026, 1, 3, tzinfo=UTC)
    assert await minion_service.create_missing('salt', ['removed'], stamp=later) == (['removed'], [])
