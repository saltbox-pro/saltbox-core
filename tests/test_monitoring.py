from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from saltbox_core.masters.services import master_service
from saltbox_core.monitoring import controllers, presence
from saltbox_core.monitoring.deps import history_window
from saltbox_core.monitoring.periods import HistoryWindowSchema, timeline
from saltbox_core.monitoring.timing import missed_at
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
def monitor(database):
    return presence.get_presence_service(presence.MasterRepository(database))


def test_future_window_and_server_cutoff(mocker):
    mocker.patch('saltbox_core.monitoring.deps.utc_now', return_value=at(10))
    assert history_window(START, at(20)).end == at(10)
    with pytest.raises(SaltBoxValidationException):
        history_window(at(11), at(20))


@pytest.mark.asyncio
@pytest.mark.parametrize('boundary', [5, 10, 12, 20, 25])
async def test_history_includes_only_intersecting_periods(database, boundary):
    from saltbox_core.monitoring.periods import PeriodRepository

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
    expected = timeline(window, list(database['availability_periods'].collection.find()))
    assert await periods.history('minion', 'm', window, session=None) == expected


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
    view = await monitor.history(row['_id'], HistoryWindowSchema(start=START, end=at(7215)), None)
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
@pytest.mark.parametrize('second,expected', [('timeout', 'unavailable'), ('succeed', 'available')])
async def test_one_task_two_pings(database, monitor, mocker, second, expected):
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted', 'availability': 'available'})
    await database.minions.insert_one({'master': 'a', 'minion_id': 'pc'})
    await database.minions.insert_one({'master': 'a', 'minion_id': 'responding'})
    await monitor.observe('a', START, ['pc', 'responding'])
    await monitor.observe('a', at(70), ['responding'])
    redis = mocker.AsyncMock()
    redis.keys.return_value = [b'lock:salt-buffer:member:current:one']
    mocker.patch.object(controllers, 'get_redis_now', return_value=redis)
    lock = mocker.AsyncMock()
    mocker.patch.object(controllers.AsyncRedisLockFactory, 'create', return_value=lock)
    mocker.patch.object(controllers, 'utc_now', side_effect=[at(60), at(80)])
    ping = mocker.patch.object(controllers, 'ping', side_effect=['timeout', second])
    sleep = mocker.patch.object(controllers.asyncio, 'sleep')
    assert await controllers.check_one(monitor.masters, monitor, 'a') == second
    sleep.assert_awaited_once_with(10)
    assert ping.await_count == 2
    row = await database.master.find_one({})
    assert row['availability'] == expected
    assert row['availability_checked_at'].replace(tzinfo=UTC) == at(80)
    assert not any(key.startswith('ping_') for key in row)
    client = await database.minions.find_one({'minion_id': 'pc'})
    assert (await database.minions.find_one({'minion_id': 'responding'}))['presence_status'] == 'online'
    if second == 'timeout':
        assert client['presence_status'] == 'unknown'
        assert (await database['availability_periods'].find_one({'kind': 'master'}))['started_at'].replace(
            tzinfo=UTC
        ) == at(60)
    else:
        assert client['presence_status'] == 'online'
    lock.acquire.return_value = False
    assert await controllers.check_one(monitor.masters, monitor, 'a') == 'pending'
    assert ping.await_count == 2


@pytest.mark.asyncio
async def test_recovery_closes_only_open_periods(database, monitor, mocker):
    await database.master.insert_one(
        {'master_id': 'a', 'status': 'accepted', 'availability': 'available', 'availability_checked_at': START}
    )
    await database.minions.insert_one({'master': 'a', 'minion_id': 'pc'})
    await monitor.observe('a', START, ['pc'])
    mocker.patch.object(master_service, 'utc_now', return_value=at(7200))
    service = master_service.get_master_service(monitor.masters)
    await service.resume_observations()
    assert missed_at(START, at(59)) is None
    assert (await database.master.find_one({}))['availability'] == 'unknown'
    await monitor.observe('a', at(7260), ['pc'], full=True)
    row = await database.minions.find_one({})
    view = await monitor.history(row['_id'], HistoryWindowSchema(start=START, end=at(7270)), None)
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
    service = master_service.get_master_service(monitor.masters)
    redis = mocker.AsyncMock()
    redis.keys.return_value = []
    mocker.patch.object(controllers, 'get_redis_now', return_value=redis)
    mocker.patch.object(controllers.AsyncRedisLockFactory, 'create', return_value=mocker.AsyncMock())
    mocker.patch.object(controllers, 'utc_now', return_value=at(7200))
    mocker.patch.object(master_service, 'utc_now', return_value=at(7200))
    mocker.patch.object(service, 'on_connect')
    ping = mocker.patch.object(controllers, 'ping', return_value='succeed')

    assert await service.ping_due('a') == 'pending'
    assert await service.ping_accepted() == {'a': 'pending'}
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
        view = await monitor.periods.history(kind, oid, window, session=None)
        gaps = [(p.started_at, p.ended_at) for p in view.periods if p.status == 'unknown']
        assert gaps == [(at(60), at(end))]
