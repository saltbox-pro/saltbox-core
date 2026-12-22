import json
import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from urllib.parse import quote_plus
from uuid import uuid4

import pytest
from bson import ObjectId
from fastapi import BackgroundTasks, FastAPI
from fastapi.testclient import TestClient
from pymongo import AsyncMongoClient
from pymongo.errors import BulkWriteError

from saltbox_bridge_messages import MasterStatus, SshPubKeyModel
from saltbox_core.masters.schemas.master_schemas import MasterCreateSchema, MasterUpdateSchema
from saltbox_core.masters.services import master_service
from saltbox_core.minion_collections.services.minion import MinionServiceDependency
from saltbox_core.monitoring.deps import history_window
from saltbox_core.monitoring.repositories.periods import PeriodRepository
from saltbox_core.monitoring.schemas.periods import HistoryWindowSchema
from saltbox_core.monitoring.services import controllers, presence
from saltbox_core.monitoring.utils.timing import missed_at
from saltbox_sdk.db.mongo.config import get_mongo
from saltbox_sdk.db.mongo.repository_base import MongoUpdateOperator
from saltbox_sdk.exceptions import SaltBoxValidationException

START = datetime(2026, 1, 1, tzinfo=UTC)


def at(seconds):
    return START + timedelta(seconds=seconds)


@pytest.mark.parametrize(('start', 'end'), [(0, 0), (1, 0), (0, 31 * 86400)])
def test_bad_windows(start, end):
    with pytest.raises(SaltBoxValidationException) as exc:
        history_window(at(start), at(end))
    assert exc.value.status_code == 422


@pytest.fixture
def database(mocked_db, mocker):
    async def transact(work):
        return await work(SimpleNamespace(session=None))

    for module in (controllers, presence, master_service):
        mocker.patch.object(module, 'transact', transact)

    mocked_db.master = mocked_db['master']
    mocked_db.minions = mocked_db['minions']
    return mocked_db


@pytest.fixture
def monitor(presence_service):
    return presence_service


def test_request_shares_presence_between_masters_and_minions(mocked_db):
    app = FastAPI()
    app.dependency_overrides[get_mongo] = lambda: mocked_db

    @app.get('/')
    def check(masters: master_service.MasterServiceDependency, minions: MinionServiceDependency):
        assert masters.presence is minions.presence
        assert masters.repo is masters.presence.masters
        assert masters.periods is masters.presence.periods

    with TestClient(app) as client:
        assert client.get('/').status_code == 200


def test_future_window_and_server_cutoff(mocker):
    mocker.patch('saltbox_core.monitoring.deps.utc_now', return_value=at(10))
    assert history_window(START, at(20)).end == at(10)
    with pytest.raises(SaltBoxValidationException):
        history_window(at(11), at(20))


@pytest.mark.asyncio
@pytest.mark.parametrize('boundary', [0, 2, 5, 10, 12, 20, 25, 30])
async def test_history_includes_only_intersecting_periods(database, boundary):
    periods = PeriodRepository(database)
    for start, end, status in [(0, 5, 'online'), (10, 20, 'offline'), (25, None, 'online')]:
        await database['availability_periods'].insert_one(
            {
                'kind': 'minion',
                'subject_id': 'm',
                'started_at': at(start),
                'ended_at': at(end) if end else None,
                'status': status,
            }
        )
    window = HistoryWindowSchema(start=at(boundary), end=at(35))
    history = await periods.get_history('minion', 'm', window, session=None)
    expected = [(0, 5, 'online'), (5, 10, 'unknown'), (10, 20, 'offline'), (20, 25, 'unknown'), (25, 35, 'online')]
    assert (history.start, history.end) == (window.start, window.end)
    assert [(p.started_at, p.ended_at, p.status) for p in history.periods] == [
        (at(max(boundary, start)), at(end), status) for start, end, status in expected if end > boundary
    ]


@pytest.mark.asyncio
async def test_list_and_reply_preserve_real_gaps(database, monitor):
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted'})
    for master, name in [('a', 'pc'), ('b', 'pc'), ('a', 'new')]:
        await database.minions.insert_one({'master': master, 'minion_id': name})
    for second in [1, 2]:
        await monitor.observe('a', at(second), ['pc'], full=True)
    await monitor.observe('a', at(10), [], full=True)
    await monitor.observe('a', at(15), ['pc'])
    row = await database.minions.find_one({'master': 'a', 'minion_id': 'pc'})
    assert row['last_activity'].replace(tzinfo=UTC) == at(15)
    assert row['presence_status'] == 'online'
    for query in [{'master': 'b'}, {'minion_id': 'new'}]:
        assert 'presence_status' not in await database.minions.find_one(query)
    periods = list(database['availability_periods'].collection.find())
    assert all('master_id' not in p for p in periods)
    view = await monitor.get_history(row['_id'], HistoryWindowSchema(start=START, end=at(7215)), None)
    assert [(p.status, p.ended_at) for p in view.periods] == [
        ('unknown', at(1)),
        ('online', at(10)),
        ('offline', at(15)),
        ('online', at(7215)),
    ]


@pytest.mark.asyncio
async def test_same_millisecond_and_rejection(database, monitor):
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted'})
    await database.minions.insert_one({'master': 'a', 'minion_id': 'pc'})
    for ids in [['pc'], [], ['pc']]:
        await monitor.observe('a', at(1), ids, full=True)
    await database.master.update_one({}, {'$set': {'status': 'rejected'}})
    await monitor.observe('a', at(2), [], full=True)
    assert (await database.minions.find_one({}))['presence_status'] == 'online'
    assert database['availability_periods'].collection.count_documents({}) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('result,expected', [('timeout', 'unavailable'), ('succeed', 'available')])
async def test_one_ping_per_check(database, monitor, mocker, result, expected):
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted', 'availability': 'available'})
    await database.minions.insert_one({'master': 'a', 'minion_id': 'pc'})
    await database.minions.insert_one({'master': 'a', 'minion_id': 'responding'})
    await monitor.observe('a', START, ['pc', 'responding'])
    await monitor.observe('a', at(62), ['responding'])
    redis = mocker.AsyncMock()
    redis.keys.return_value = [b'lock:salt-buffer:member:current:one']
    mocker.patch.object(controllers, 'get_redis_now', return_value=redis)
    lock = mocker.AsyncMock()
    mocker.patch.object(controllers.AsyncRedisLockFactory, 'create', return_value=lock)
    mocker.patch.object(controllers, 'utc_now', side_effect=[at(60), at(65)])
    ping = mocker.patch.object(controllers, 'ping', return_value=result)
    assert await controllers.check_one(monitor.masters, monitor, 'a') == result
    ping.assert_awaited_once_with('a')
    row = await database.master.find_one({})
    assert row['availability'] == expected
    assert row['availability_checked_at'].replace(tzinfo=UTC) == at(65)
    assert not any(key.startswith('ping_') for key in row)
    client = await database.minions.find_one({'minion_id': 'pc'})
    assert (await database.minions.find_one({'minion_id': 'responding'}))['presence_status'] == 'online'
    if result == 'timeout':
        assert client['presence_status'] == 'unknown'
        assert (await database['availability_periods'].find_one({'kind': 'master'}))['started_at'].replace(
            tzinfo=UTC
        ) == at(60)
    else:
        assert client['presence_status'] == 'online'
    lock.acquire.return_value = False
    assert await controllers.check_one(monitor.masters, monitor, 'a') == 'pending'
    ping.assert_awaited_once_with('a')


@pytest.mark.asyncio
async def test_manual_ping_returns_before_refresh(database, monitor, mocker):
    from saltbox_core.masters.routers.system_route import router

    await database.master.insert_one(
        {'master_id': 'a', 'status': 'accepted', 'availability': 'unavailable', 'availability_checked_at': START}
    )
    await database.master.insert_one({'master_id': 'b', 'status': 'accepted', 'availability': 'available'})
    service = master_service.get_master_service(monitor.masters, monitor)
    redis = mocker.AsyncMock()
    redis.keys.return_value = [b'lock:salt-buffer:member:current:one']
    mocker.patch.object(controllers, 'get_redis_now', return_value=redis)
    mocker.patch.object(controllers.AsyncRedisLockFactory, 'create', side_effect=lambda _: mocker.AsyncMock())
    ping = mocker.patch.object(controllers, 'ping', side_effect={'a': 'succeed', 'b': 'timeout'}.__getitem__)
    events = []

    async def connected(name, last_check):
        events.append(('refresh', name, last_check.replace(tzinfo=UTC)))

    async def send(message):
        if message['type'] == 'http.response.body':
            events.append(('response', json.loads(message['body'])))

    mocker.patch.object(service, 'on_connect', connected)
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[master_service.get_master_service] = lambda: service
    scope = {'type': 'http', 'method': 'POST', 'path': '/system/ping-masters', 'headers': [], 'query_string': b''}
    await app(scope, mocker.AsyncMock(), send)

    assert ping.await_count == 2
    assert events == [('response', {'a': 'succeed', 'b': 'timeout'}), ('refresh', 'a', START)]


@pytest.mark.asyncio
async def test_recovery_closes_only_open_periods(database, monitor, mocker):
    await database.master.insert_one(
        {'master_id': 'a', 'status': 'accepted', 'availability': 'available', 'availability_checked_at': START}
    )
    await database.minions.insert_one({'master': 'a', 'minion_id': 'pc'})
    await monitor.observe('a', START, ['pc'])
    mocker.patch.object(master_service, 'utc_now', return_value=at(7200))
    service = master_service.get_master_service(monitor.masters, monitor)
    await service.resume_observations()
    assert missed_at(START, at(59)) is None
    assert (await database.master.find_one({}))['availability'] == 'unknown'
    await monitor.observe('a', at(7260), ['pc'], full=True)
    row = await database.minions.find_one({})
    view = await monitor.get_history(row['_id'], HistoryWindowSchema(start=START, end=at(7270)), None)
    assert [(p.status, p.ended_at) for p in view.periods] == [
        ('online', at(60)),
        ('unknown', at(7260)),
        ('online', at(7270)),
    ]


@pytest.mark.asyncio
async def test_ping_before_recovery_preserves_both_gaps(database, monitor, mocker):
    master = await database.master.insert_one(
        {'master_id': 'a', 'status': 'accepted', 'availability': 'available', 'availability_checked_at': START}
    )
    client = await database.minions.insert_one({'master': 'a', 'minion_id': 'pc'})
    await monitor.periods.transition('master', [master.inserted_id], 'available', START, None)
    await monitor.observe('a', START, ['pc'])
    service = master_service.get_master_service(monitor.masters, monitor)
    redis = mocker.AsyncMock()
    redis.keys.return_value = []
    mocker.patch.object(controllers, 'get_redis_now', return_value=redis)
    mocker.patch.object(controllers.AsyncRedisLockFactory, 'create', return_value=mocker.AsyncMock())
    mocker.patch.object(controllers, 'utc_now', return_value=at(7200))
    mocker.patch.object(master_service, 'utc_now', return_value=at(7200))
    mocker.patch.object(service, 'on_connect')
    ping = mocker.patch.object(controllers, 'ping', return_value='succeed')

    assert await service.ping_due('a') == 'pending'
    background = BackgroundTasks()
    assert await service.ping_accepted(background) == {'a': 'pending'}
    assert not background.tasks
    ping.assert_not_awaited()

    # A reply from a manager generation that stopped mid-check is stale too.
    redis.keys.return_value = [b'lock:salt-buffer:member:old:one']
    redis.exists.return_value = 0
    assert await service.ping_due('a') == 'unknown'
    assert (await database.master.find_one({}))['availability_checked_at'].replace(tzinfo=UTC) == START

    await service.resume_observations()
    redis.exists.return_value = 1
    redis.keys.return_value = [b'lock:salt-buffer:member:current:one']
    assert await service.ping_due('a') == 'succeed'
    await monitor.observe('a', at(7260), ['pc'], full=True)
    window = HistoryWindowSchema(start=START, end=at(7320))
    for kind, oid, end in [('master', master.inserted_id, 7200), ('minion', client.inserted_id, 7260)]:
        view = await monitor.periods.get_history(kind, oid, window, session=None)
        gaps = [(p.started_at, p.ended_at) for p in view.periods if p.status == 'unknown']
        assert gaps == [(at(60), at(end))]


@pytest.mark.asyncio
async def test_rejection_requires_explicit_service_operation(database, monitor, mocker):
    service = master_service.get_master_service(monitor.masters, monitor)
    key = SshPubKeyModel(type_name='test', public_key='test')
    oid = await service.create(
        MasterCreateSchema(
            master_id='master-a',
            title='Controller',
            status=MasterStatus.ACCEPTED,
            salt_conf_pubkey=key,
            sshfs_pubkey=key,
        )
    )
    for name in ('pc', 'laptop'):
        await database.minions.insert_one({'master': 'master-a', 'minion_id': name})
    await database.minions.insert_one({'master': 'master-b', 'minion_id': 'pc', 'presence_status': 'online'})
    await monitor.periods.transition('master', [oid], 'available', at(0), None)
    await monitor.observe('master-a', at(1), ['pc', 'laptop'], full=True)
    await monitor.observe('master-a', at(2), ['pc'], full=True)
    periods = database['availability_periods'].collection
    before = list(periods.find())
    for method in (service.update, service.update_or_create, service.bulk_update):
        with pytest.raises(SaltBoxValidationException):
            await method({}, {'status': 'rejected'})
        with pytest.raises(SaltBoxValidationException):
            await method({}, {'title': 'status'}, operator=MongoUpdateOperator.rename)
    with pytest.raises(SaltBoxValidationException):
        await service.update(oid, MasterUpdateSchema(title='New title', status=MasterStatus.REJECTED))
    assert (await service.get(oid)).status == MasterStatus.ACCEPTED
    assert list(periods.find()) == before

    mocker.patch.object(master_service, 'utc_now', return_value=at(3))
    assert (await service.reject(oid)).status == MasterStatus.REJECTED
    assert periods.count_documents({'ended_at': None}) == 0
    assert periods.count_documents({'ended_at': at(3)}) == 3
    assert periods.count_documents({'ended_at': at(2)}) == 1
    assert database.minions.collection.count_documents({'master': 'master-a', 'presence_status': 'unknown'}) == 2
    assert (await database.minions.find_one({'master': 'master-b'}))['presence_status'] == 'online'
    await monitor.observe('master-a', at(4), ['pc'])
    assert periods.count_documents({'ended_at': None}) == 0
    await service.accept(oid)
    await monitor.observe('master-a', at(5), ['pc'])
    assert periods.count_documents({'started_at': at(5), 'ended_at': None}) == 1


@pytest.mark.asyncio
async def test_failed_period_batch_rolls_back_observations_and_history():
    socket = os.getenv('TEST_MONGO_SOCKET')
    if not socket:
        pytest.skip('Requires an isolated MongoDB replica set socket')
    async with AsyncMongoClient('mongodb://' + quote_plus(socket), directConnection=True) as client:
        db = client[f'test_periods_{uuid4().hex}']
        try:
            periods = PeriodRepository(db)
            await periods.create_collection()
            clients = presence.PresenceRepository(db)
            ids = [ObjectId(), ObjectId()]
            await db.minions.insert_many([{'_id': oid, 'presence_status': 'online'} for oid in ids])
            async with client.start_session() as session:
                async with await session.start_transaction():
                    await periods.transition('minion', [], 'online', at(0), session)
                    await periods.transition('minion', ids, 'online', at(0), session)
                    await periods.transition('minion', ids, 'offline', at(1), session)
                    window = HistoryWindowSchema(start=at(0.5), end=at(2))
                    history = await periods.get_history('minion', ids[0], window, session=session)
                    assert [(p.status, p.started_at, p.ended_at) for p in history.periods] == [
                        ('online', window.start, at(1)),
                        ('offline', at(1), window.end),
                    ]
                    await periods.transition('minion', ids, 'online', at(1), session)
                before = await periods.collection.find().sort('_id').to_list()
                assert len(before) == 4
                assert all(row['status'] == 'online' for row in before)
                assert sum(row['ended_at'] is None for row in before) == 2
                with pytest.raises(BulkWriteError) as failure:
                    async with await session.start_transaction():
                        await clients.record(ids, 'offline', at(2), session)
                        # The repeated id violates unique_open_period after the previous periods close.
                        await periods.transition('minion', [*ids, ids[0]], 'offline', at(2), session)
                assert failure.value.details['writeErrors'][0]['code'] == 11000
                assert await periods.collection.find().sort('_id').to_list() == before
                assert await db.minions.count_documents({'presence_status': 'online'}) == len(ids)
        finally:
            await client.drop_database(db.name)
