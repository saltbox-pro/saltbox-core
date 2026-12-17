from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from saltbox_core.monitoring import controllers, presence
from saltbox_core.monitoring.controllers import decide, missed_at
from saltbox_core.monitoring.periods import Window, history_window, timeline
from saltbox_core.monitoring.presence import Observation, observation_policy
from saltbox_sdk.exceptions import SaltBoxValidationException

START = datetime(2026, 1, 1, tzinfo=UTC)


def at(seconds):
    return START + timedelta(seconds=seconds)


def test_failed_ping_retry_recovery_and_gap():
    row, events = decide({}, START, True)
    assert events == [('available', START)]
    row, events = decide(row, at(60), False)
    assert not events and row['ping_retry'] == at(70)
    manual, events = decide(row, at(65), False)
    assert not events and manual['ping_retry'] == at(70)
    recovered, events = decide(manual, at(67), True)
    assert not events and recovered['ping_retry'] is None
    row, events = decide(manual, at(70), False)
    assert events == [('unavailable', at(60))]
    row, events = decide(row, at(75), True)
    assert events == [('available', at(75))]
    assert missed_at(row, at(147)) == at(120)
    row, events = decide(row, at(147), True)
    assert events == [('unknown', at(120)), ('available', at(147))]
    assert row['ping_due'] == at(207)


def test_crash_in_flight_or_during_retry():
    row, _ = decide({}, START, True)
    row['ping_started'] = at(60)
    assert missed_at(row, at(61)) is None
    assert missed_at(row, at(75)) == at(60)
    row['ping_started'] = None
    row, _ = decide(row, at(60), False)
    row, events = decide(row, at(81), False)
    assert events == [('unknown', at(70))]
    assert row['ping_retry'] == at(91)


def test_unavailable_broker_does_not_count_as_failed_ping():
    row, _ = decide({}, START, True)
    row, events = decide(row, at(60), None)
    assert events == [('unknown', at(60))]
    assert row['ping_retry'] is None


@pytest.mark.parametrize('interval', [60, 75, 120])
def test_transport(interval):
    opts = {'presence_events': True, 'loop_interval': interval, 'transport': 'zeromq', 'minion_data_cache': True}
    assert observation_policy(opts, START) == (True, at(2.5 * interval))
    assert observation_policy(opts | {'transport': 'tcp'}, START) == (True, None)
    for change in [{'presence_events': False}, {'minion_data_cache': False}, {'loop_interval': 0.5}]:
        assert not observation_policy(opts | change, START)[0]


def test_reconnect_and_late_message():
    row = Observation('online', START, expires=at(150))
    pending, events = presence.Signal(at(60), 'missing', at(210)).apply(row, START)
    assert not events and pending.lost == at(60)
    pending, events = presence.Signal(at(62), 'missing', at(212)).apply(pending, START)
    assert not events and pending.lost == at(60)
    returned, events = presence.Signal(at(68), 'present', at(212)).apply(pending, START)
    assert not events and returned.lost is None
    offline, events = pending.advance(at(75))
    assert events == [('offline', at(60))]
    assert offline.advance(at(100))[1] == []
    returned, events = presence.Signal(at(77), 'present', at(230)).apply(pending, START)
    assert events == [('offline', at(60)), ('online', at(77))]


def test_observation_loss_cancels_pending_absence():
    pending = Observation('online', at(60), at(60), at(68))
    row, events = pending.advance(at(120))
    assert events == [('unknown', at(68))]
    assert row.lost is None
    assert Observation('online', START).advance(at(86400))[1] == []


def test_history_clipping_merging_and_expiry():
    window = Window(start=at(20), end=at(130))
    rows = [
        {'status': 'online', 'started_at': START, 'ended_at': at(35)},
        {'status': 'online', 'started_at': at(35), 'ended_at': at(50)},
        {'status': 'offline', 'started_at': at(90), 'ended_at': None},
    ]
    result = timeline(window, rows, at(110))
    assert [(p.status, p.started_at, p.ended_at) for p in result.periods] == [
        ('online', at(20), at(50)),
        ('unknown', at(50), at(90)),
        ('offline', at(90), at(110)),
        ('unknown', at(110), at(130)),
    ]
    assert timeline(window, [], None).periods[0].status == 'unknown'
    assert rows[-1]['ended_at'] is None


@pytest.mark.parametrize(('start', 'end'), [(0, 0), (1, 0), (0, 31 * 86400)])
def test_bad_windows(start, end):
    with pytest.raises(SaltBoxValidationException) as exc:
        history_window(at(start), at(end))
    assert exc.value.status_code == 422


@pytest.fixture
def database(mocked_db, mocker):
    async def transact(work):
        return await work(SimpleNamespace(session=None))

    for module in (controllers, presence):
        mocker.patch.object(module, 'transact', transact)
        mocker.patch.object(module, 'utc_now', return_value=at(40))
    mocked_db.master = mocked_db['master']
    mocked_db.minions = mocked_db['minions']
    return mocked_db


@pytest.fixture
def monitor(database):
    return presence.get_presence_service(presence.MasterRepository(database))


async def configure(database, options):
    result = await database.master.insert_one(
        {'master_id': 'a', 'status': 'accepted', 'configuration': {'confirmed_at': START, 'revision': 1}}
    )
    await database['master_configurations'].insert_one(
        {
            'controller_id': result.inserted_id,
            'revision': 1,
            'applied_at': START,
            'snapshot': {'running': {'salt': options}},
        }
    )


@pytest.mark.asyncio
async def test_empty_list_response_duplicate_and_pause(database, monitor):
    options = {'transport': 'zeromq', 'presence_events': True, 'loop_interval': 120, 'minion_data_cache': True}
    await configure(database, options)
    for name in ['a', 'b']:
        await database.minions.insert_one({'master': name, 'minion_id': 'same'})
    for _ in range(2):
        await monitor.observe('a', at(1.123456), ['same'], full=True)
    await monitor.observe('a', at(10), [], full=True)
    await monitor.observe('a', at(15), ['same'], response=True)
    await monitor.observe('a', at(12), [], lost=['same'])
    row = await database.minions.find_one({'master': 'a'})
    assert presence.Observation.read(row) == Observation('online', at(15), expires=at(310))
    assert 'presence_status' not in await database.minions.find_one({'master': 'b'})
    await monitor.observe('a', at(20), [], lost=['same'])
    await monitor.pause_observations('a', at(25), None)
    periods = list(database['availability_periods'].collection.find())
    assert len(periods) == 1
    assert periods[0]['status'] == 'online'
    assert periods[0]['ended_at'].replace(tzinfo=UTC) == at(25)
    row = await database.minions.find_one({'master': 'a'})
    assert presence.Observation.read(row) == Observation('unknown', at(25))


@pytest.mark.asyncio
@pytest.mark.parametrize('interval', [2, 60])
async def test_ping_timeout_preserves_retry_and_first_failure(database, mocker, interval):
    from saltbox_core.masters.repositories.master_repository import MasterRepository
    from saltbox_core.masters.services.master_service import get_master_service

    master = await database.master.insert_one({'master_id': 'a', 'status': 'accepted'})
    service = get_master_service(MasterRepository(database))
    mocker.patch.object(controllers.SETTINGS, 'master_ping_interval', interval)
    clock = mocker.patch.object(controllers, 'utc_now', return_value=START)

    async def ping(name):
        if clock.return_value == START:
            return 'succeed'
        clock.return_value += timedelta(seconds=controllers.PING_TIMEOUT)
        return 'timeout'

    mocker.patch.object(controllers, 'ping', side_effect=ping)
    assert await service.ping_due('a') == 'succeed'
    clock.return_value = at(interval)
    assert await service.ping_due('a') == 'timeout'
    assert await service.ping_due('a') == 'pending'
    clock.return_value += timedelta(seconds=10)
    assert await service.ping_due('a') == 'timeout'
    assert sequence(database, master.inserted_id) == [
        ('available', START, at(interval)),
        ('unavailable', at(interval), None),
    ]


@pytest.mark.asyncio
async def test_concurrent_ping_and_late_result(database, mocker):
    from saltbox_core.masters.repositories.master_repository import MasterRepository
    from saltbox_core.masters.services.master_service import get_master_service

    await database.master.insert_one({'master_id': 'a', 'status': 'accepted'})
    service = get_master_service(MasterRepository(database))

    async def reject_during_ping(name):
        assert await service.ping_accepted() == {name: 'pending'}
        await database.master.update_one({'master_id': name}, {'$set': {'status': 'rejected', 'ping_token': None}})
        return 'succeed'

    ping = mocker.patch.object(controllers, 'ping', side_effect=reject_during_ping)
    assert await service.ping_due('a') == 'unknown'
    ping.assert_awaited_once()
    assert await database['availability_periods'].count_documents({}) == 0


def test_future_window_and_server_cutoff(mocker):
    mocker.patch('saltbox_core.monitoring.periods.utc_now', return_value=at(10))
    assert history_window(START, at(20)).end == at(10)
    with pytest.raises(SaltBoxValidationException):
        history_window(at(11), at(20))


@pytest.mark.asyncio
@pytest.mark.parametrize('order', ['AB', 'BA'])
@pytest.mark.parametrize('reason', ['lost', 'expiry', 'exact_expiry'])
async def test_batch_closes_previous_period_before_opening_return(database, monitor, order, reason):
    options = {'transport': 'zeromq', 'presence_events': True, 'loop_interval': 8, 'minion_data_cache': True}
    await configure(database, options)
    for name in order:
        await database.minions.insert_one({'master': 'a', 'minion_id': name})

    await monitor.observe('a', at(25), ['B'])
    if reason == 'lost':
        await monitor.observe('a', at(26), [], lost=['B'])
    returned = at(45 if reason == 'exact_expiry' else 46)
    await monitor.observe('a', returned, ['A', 'B'], full=True)
    await monitor.observe('a', returned, ['A', 'B'], full=True)

    row = await database.minions.find_one({'minion_id': 'B'})
    assert row['presence_status'] == 'online'
    periods = database['availability_periods'].collection.find({'subject_id': row['_id']}).sort('started_at', 1)
    expected = (
        [('online', at(25), at(26)), ('offline', at(26), returned)]
        if reason == 'lost'
        else [('online', at(25), at(45))]
    )
    expected.append(('online', returned, None))
    assert [
        (r['status'], r['started_at'].replace(tzinfo=UTC), r['ended_at'] and r['ended_at'].replace(tzinfo=UTC))
        for r in periods
    ] == expected


@pytest.mark.parametrize('value', [2**31, 2**53 - 1, 1e300, float('inf'), 'invalid', True])
def test_unusable_external_interval_falls_back_to_positive_signals(value):
    opts = {'transport': 'zeromq', 'presence_events': True, 'minion_data_cache': True, 'loop_interval': value}
    assert observation_policy(opts, START) == observation_policy({}, START)
    assert observation_policy(opts | {'transport': 'tcp'}, START) == (True, None)


def test_largest_editable_interval_has_a_valid_deadline():
    from saltbox_core.masters.services.configuration import editor_fields

    maximum = editor_fields('salt', 'loop_interval')['maximum']
    opts = {'transport': 'zeromq', 'presence_events': True, 'minion_data_cache': True, 'loop_interval': maximum}
    assert maximum == 2**31 - 1
    assert observation_policy(opts, START) == (True, at(2.5 * maximum))


@pytest.mark.asyncio
async def test_lookup_past_options_in_transaction(database, mocker):
    session = object()
    await configure(database, {'loop_interval': 75, 'log_level': 'warning'})
    read = mocker.spy(database.master, 'aggregate')
    _, options = await presence.MasterRepository(database).observation_source('a', at(20), session)
    assert options == {'loop_interval': 75}
    read.assert_awaited_once()
    assert read.await_args.kwargs['session'] is session


@pytest.mark.asyncio
async def test_dispatch_and_expiry_are_independent(mocker):
    from saltbox_core.monitoring import tiq_tasks as tasks
    from saltbox_core.tkq import queue_default
    from saltbox_sdk.utilities.taskiq import TaskAlreadyRunningException

    for job, interval in ((tasks.dispatch_controller_checks, 1), (tasks.expire_client_observations, 5)):
        assert job.labels['schedule'] == [{'interval': interval, 'labels': {'queue_name': queue_default.name}}]
    assert tasks.check_controller.labels['unique_kwargs'] == ['name']
    enqueue = mocker.patch.object(tasks.check_controller, 'kiq', side_effect=[TaskAlreadyRunningException(), None])
    masters = SimpleNamespace(due_controllers=mocker.AsyncMock(return_value=['busy', 'other']))
    await tasks.dispatch_controller_checks(service=masters)
    assert [call.args for call in enqueue.await_args_list] == [('busy',), ('other',)]
    clients = SimpleNamespace(expire_observations=mocker.AsyncMock())
    await tasks.expire_client_observations(service=clients)
    clients.expire_observations.assert_awaited_once_with()


@pytest.mark.asyncio
@pytest.mark.parametrize('delay', [8, 15, 16])
async def test_late_delivery_respects_reconnect_window(database, monitor, delay):
    options = {'transport': 'tcp', 'presence_events': True}
    await configure(database, options)
    await database.minions.insert_one({'master': 'a', 'minion_id': 'm'})
    await monitor.observe('a', at(1), ['m'])
    await monitor.observe('a', at(10), [], lost=['m'])
    await monitor.expire()
    assert (await database.minions.find_one({'minion_id': 'm'}))['presence_status'] == 'offline'
    for _ in range(2):
        await monitor.observe('a', at(10 + delay), ['m'])
    periods = list(database['availability_periods'].collection.find().sort('started_at', 1))
    assert [p['status'] for p in periods] == (['online'] if delay < 15 else ['online', 'offline', 'online'])
    assert periods[0]['started_at'].replace(tzinfo=UTC) == at(1)
    assert periods[-1]['ended_at'] is None


def test_late_ping_claim_keeps_first_missed_deadline():
    row, _ = decide({}, START, True)
    row['ping_started'] = at(84)
    assert missed_at(row, at(85)) == at(60)
    assert decide(row, at(103), True)[1] == [('unknown', at(60)), ('available', at(103))]


async def init_client(db, transport='tcp', **fields):
    opts = {'transport': transport, 'presence_events': True, 'loop_interval': 60, 'minion_data_cache': True}
    await configure(db, opts)
    return (await db.minions.insert_one({'master': 'a', 'minion_id': 'm', **fields})).inserted_id


def sequence(db, oid):
    return [
        (r['status'], r['started_at'].replace(tzinfo=UTC), r['ended_at'] and r['ended_at'].replace(tzinfo=UTC))
        for r in db['availability_periods'].collection.find({'subject_id': oid}).sort('started_at', 1)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('transport', ['zeromq', 'tcp'])
@pytest.mark.parametrize('order', ['0123', '0213', '0321', '0312', '0132', '0231'])
async def test_history_uses_salt_time_even_after_more_confirmations(database, monitor, transport, order):
    oid = await init_client(database, transport)
    events = [(1, ['m']), (10, []), (28, ['m']), (33, ['m'])]
    for key in order + order:
        when, present = events[int(key)]
        await monitor.observe('a', at(when), present, full=True)
    assert sequence(database, oid) == [('online', at(1), at(10)), ('offline', at(10), at(28)), ('online', at(28), None)]
    row = await database.minions.find_one({'_id': oid})
    assert presence.Observation.read(row).stamp == at(33)
    assert row['last_activity'].replace(tzinfo=UTC) == at(33)


@pytest.mark.asyncio
@pytest.mark.parametrize('delay', [7, 15, 16])
async def test_delayed_job_return_fixes_closed_periods(database, monitor, delay):
    oid = await init_client(database)
    await monitor.observe('a', at(1), ['m'])
    await monitor.observe('a', at(10), [], lost=['m'])
    await monitor.expire()
    await monitor.observe('a', at(33), ['m'])
    await monitor.observe('a', at(10 + delay), ['m'], response=True)
    expected = (
        [('online', at(1), None)]
        if delay < 15
        else [('online', at(1), at(10)), ('offline', at(10), at(10 + delay)), ('online', at(10 + delay), None)]
    )
    assert sequence(database, oid) == expected
    assert (await database.minions.find_one({'_id': oid}))['last_activity'].replace(tzinfo=UTC) == at(33)


@pytest.mark.asyncio
async def test_delayed_return_after_expiry_does_not_revive_stale_client(database, monitor, mocker):
    oid = await init_client(database)
    mocker.patch.object(presence, 'utc_now', return_value=at(300))
    await monitor.observe('a', at(1), ['m'], response=True)
    await monitor.observe('a', at(51), ['m'], response=True)
    assert sequence(database, oid) == [('online', at(1), at(141))]
    assert presence.Observation.read(await database.minions.find_one({'_id': oid})).status == 'unknown'


@pytest.mark.asyncio
async def test_re_registration_never_adopts_earlier_signals(database, monitor):
    oid = await init_client(database, created=at(18))
    await monitor.observe('a', at(10), ['m'], response=True)
    await monitor.observe('a', at(12), ['m'], full=True)
    assert not sequence(database, oid)
    await monitor.observe('a', at(21), ['m'])
    await monitor.observe('a', at(1), ['m'])
    assert sequence(database, oid) == [('online', at(21), None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('transport', ['tcp', 'zeromq'])
async def test_confirmed_gap_keeps_newer_observations(database, monitor, transport):
    oid = await init_client(database, transport)
    await monitor.observe('a', at(1), ['m'])
    await monitor.observe('a', at(24), ['m'])
    await monitor.pause_observations('a', at(17), None)
    assert sequence(database, oid) == [('online', at(1), at(17)), ('online', at(24), None)]
    await monitor.lost_observation('a', {'_stamp': at(28).isoformat(), 'lost': ['other']}, full=False)
    assert sequence(database, oid)[-1][-1] is None
    await monitor.lost_observation('a', {'_stamp': at(30).isoformat(), 'lost': ['m']}, full=False)
    assert sequence(database, oid)[-1][-1] == at(30)


@pytest.mark.asyncio
async def test_batch_groups_by_modified_fields_only(database, monitor, mocker):
    await init_client(
        database, presence_status='offline', presence_stamp=at(2), last_activity=at(1), presence_disconnected=at(1)
    )
    for i in range(1, 21):
        await database.minions.insert_one(
            {
                'master': 'a',
                'minion_id': str(i),
                'presence_status': 'offline',
                'presence_disconnected': at(i / 1000),
                'last_activity': at(1),
                'presence_stamp': at(2),
            }
        )
    bulk = mocker.spy(database.minions, 'bulk_write')
    await monitor.observe('a', at(22), [], full=True)
    bulk.assert_awaited_once()
    operations = bulk.await_args.args[0]
    assert len(operations) == 1
    assert 'presence_disconnected' not in operations[0]._doc['$set']
    assert len(operations[0]._filter['_id']['$in']) == 21


@pytest.mark.asyncio
async def test_loss_before_first_confirmation_is_unknown_in_both_orders(database, monitor):
    oid = await init_client(database)
    await monitor.observe('a', at(30), ['m'])
    await monitor.observe('a', at(10), [], full=True)
    assert sequence(database, oid) == [('online', at(30), None)]
    await monitor.observe('a', at(1), ['m'])
    assert sequence(database, oid) == [('online', at(1), at(10)), ('offline', at(10), at(30)), ('online', at(30), None)]


@pytest.mark.asyncio
async def test_lost_signal_after_a_stream_gap_cannot_extend_the_gap_as_offline(database, monitor):
    oid = await init_client(database)
    await monitor.pause_observations('a', at(3), None)
    await monitor.observe('a', at(1), ['m'])
    assert sequence(database, oid) == [('online', at(1), at(3))]
    await monitor.observe('a', at(10), [], lost=['m'])
    await monitor.expire()
    await monitor.observe('a', at(17), ['m'], response=True)
    assert sequence(database, oid) == [('online', at(1), at(3)), ('online', at(17), None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('sweep', [False, True])
async def test_sweep_before_a_response_does_not_change_its_timeout(database, monitor, mocker, sweep):
    oid = await init_client(database)
    mocker.patch.object(presence, 'utc_now', return_value=at(10))
    await monitor.observe('a', at(1), ['m'])
    await monitor.observe('a', at(10), [], lost=['m'])
    if sweep:
        mocker.patch.object(presence, 'utc_now', return_value=at(25))
        await monitor.expire()
    mocker.patch.object(presence, 'utc_now', return_value=at(121))
    await monitor.observe('a', at(28), ['m'], response=True)
    assert sequence(database, oid) == [
        ('online', at(1), at(10)),
        ('offline', at(10), at(28)),
        ('online', at(28), at(118)),
    ]


@pytest.mark.asyncio
async def test_repair_after_hot_window_overflow_preserves_distinct_clients(database, monitor, mocker):
    mocker.patch.object(presence, 'utc_now', return_value=at(150))
    oid = await init_client(database)
    other = (await database.minions.insert_one({'master': 'a', 'minion_id': 'other'})).inserted_id
    for t in (1, *range(30, 124)):
        await monitor.observe('a', at(t), ['m', 'other'], full=True)
    for _ in range(2):
        await monitor.observe('a', at(10), [], lost=['m'])
        assert sequence(database, oid) == [
            ('online', at(1), at(10)),
            ('offline', at(10), at(30)),
            ('online', at(30), None),
        ]
    await monitor.observe('a', at(19), ['m'], response=True)
    assert sequence(database, oid) == [('online', at(1), None)]
    assert sequence(database, other) == [('online', at(1), None)]
    assert len((await database.minions.find_one({'_id': oid}))['presence_recent']) <= presence.RECENT


@pytest.mark.asyncio
async def test_initial_event_may_be_retried_for_its_own_registration_only(database, monitor):
    oid = await init_client(database, created=at(31), presence_registration=at(30))
    for _ in range(2):
        await monitor.observe('a', at(30), ['m'], full=True)
    await monitor.observe('a', at(1), ['m'])
    assert sequence(database, oid) == [('online', at(30), None)]


def test_manual_retry_cannot_hide_a_missed_scheduled_ping():
    row, _ = decide({}, START, True)
    row, _ = decide(row, at(55), False)
    assert missed_at(row, at(80)) == at(60)


@pytest.mark.asyncio
async def test_exhausted_presence_event_retries_only_the_gap_marker(mocker):
    from saltbox_core.monitoring.tiq_tasks import mark_presence_gap
    from saltbox_core.salt.events_handler import SaltEventsHandler

    handler = object.__new__(SaltEventsHandler)
    enqueue = mocker.patch.object(mark_presence_gap, 'kiq')
    marker = {'_stamp': at(10).isoformat(), 'new': [], 'lost': ['m']}
    await handler.push_failed_event('a', 'salt/presence/change', marker | {'private': 'ignored'}, 9999)
    enqueue.assert_awaited_once_with('a', marker, False)
    assert mark_presence_gap.labels['retry_on_error']
    await handler.push_failed_event('a', 'salt/job/1/ret/m', marker, 9999)
    enqueue.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('order', [(10, 30), (30, 10)])
async def test_first_signal_keeps_legacy_activity_for_delayed_absences(database, monitor, order):
    oid = await init_client(database, last_activity=at(1))
    for t in order:
        await monitor.observe('a', at(t), ['m'] if t == 30 else [], full=True)
    assert sequence(database, oid) == [('offline', at(10), at(30)), ('online', at(30), None)]


@pytest.mark.asyncio
async def test_archive_reads_only_the_affected_suffix_and_detaches_deleted_subjects(database, monitor, mocker):
    mocker.patch.object(presence, 'utc_now', return_value=at(250))
    oid = await init_client(database)
    other = (await database.minions.insert_one({'master': 'a', 'minion_id': 'other'})).inserted_id
    for t in range(1, 111):
        await monitor.observe('a', at(t), ['m', 'other'], full=True)
    blocks = database['presence_signals']
    original = list(blocks.collection.find().sort('until', 1))
    assert len(original) >= 4
    find = mocker.spy(blocks, 'find')
    await monitor.observe('a', at(75), ['m', 'other'], full=True)
    assert find.call_args.args[0]['until'] == {'$gte': at(75)}
    assert list(blocks.collection.find().sort('until', 1)) == original
    await monitor.pause_observations('a', at(75.5), None, ['m'])
    assert sequence(database, oid) == [('online', at(1), at(75.5)), ('online', at(76), None)]
    assert sequence(database, other) == [('online', at(1), None)]
    assert blocks.collection.find_one({'_id': original[0]['_id']}) == original[0]
    archive = presence.SignalRepository(database)
    await archive.detach([oid], None)
    assert not list(blocks.collection.find({'subjects': oid}))
    assert blocks.collection.count_documents({'subjects': other}) == len(original)
    await archive.detach([other], None)
    assert not blocks.collection.count_documents({})


@pytest.mark.asyncio
@pytest.mark.parametrize('expires', [None, 48, 20])
async def test_history_and_card_do_not_wait_for_expiry_worker(database, mocker, expires):
    from saltbox_core.minion_collections.schemas.minion import MinionActivityFieldsMixin

    for module in ('monitoring.presence_repository', 'minion_collections.schemas.minion'):
        mocker.patch('saltbox_core.' + module + '.utc_now', return_value=at(40))
    oid = await init_client(
        database, presence_status='online', presence_lost=at(10), presence_expires=at(expires) if expires else None
    )
    card = MinionActivityFieldsMixin.model_validate(await database.minions.find_one({'_id': oid}))
    assert card.presence_status == ('unknown' if expires == 20 else 'offline')
    assert card.is_not_active
    assert 'presence_lost' not in card.model_dump()
    cutoff, offline = await presence.PresenceRepository(database).deadlines(oid, session=None)
    rows = [{'status': 'online', 'started_at': at(1), 'ended_at': None}]
    chart = timeline(Window(start=at(1), end=at(40)), rows, cutoff, offline)
    expected = [('online', at(20)), ('unknown', at(40))] if expires == 20 else [('online', at(10)), ('offline', at(40))]
    assert [(p.status, p.ended_at) for p in chart.periods] == expected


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
    window = Window(start=at(boundary), end=at(35))
    expected = timeline(window, list(database['availability_periods'].collection.find()))
    assert await periods.history('minion', 'm', window, session=None) == expected


@pytest.mark.asyncio
async def test_first_pending_snapshot_uses_running_tcp(database, monitor, mocker):
    oid = await init_client(database)
    await database['master_configurations'].update_one(
        {'revision': 1},
        {'$set': {'applied_at': None, 'saved_at': START, 'snapshot.saved.bridge.expire': 120}},
    )
    mocker.patch.object(presence, 'utc_now', return_value=at(160))
    await monitor.observe('a', at(1), ['m'])
    assert sequence(database, oid) == [('online', at(1), None)]
    await monitor.observe('a', at(121), [], lost=['m'])
    assert sequence(database, oid) == [('online', at(1), at(121)), ('offline', at(121), None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('order', [(10, 40), (40, 10)])
async def test_legacy_presence_uses_observations_in_event_order(database, monitor, order):
    oid = await init_client(database, last_activity=at(35))
    for when in order:
        await monitor.observe('a', at(when), ['m'])
    assert sequence(database, oid) == [('online', at(10), None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('order', [(5, 10), (10, 5), (5, 10, 40), (40, 10, 5), (10, 40, 5), (5, 40, 10)])
async def test_old_salt_events_do_not_cancel_newer_legacy_activity(database, monitor, order):
    oid = await init_client(database, last_activity=at(35))
    for when in order:
        if when == 10:
            await monitor.observe('a', at(10), [], lost=['m'])
        else:
            await monitor.observe('a', at(when), ['m'])
    row = await database.minions.find_one({'_id': oid})
    assert row['presence_status'] == 'online'
    assert row['last_activity'].replace(tzinfo=UTC) == at(max(35, *order))
    assert sequence(database, oid) == [('online', at(5), at(10)), ('offline', at(10), at(35)), ('online', at(35), None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('signal', ['lost', 'missing', 'gap'])
async def test_old_absence_preserves_more_recent_legacy_activity(database, monitor, signal):
    oid = await init_client(database, last_activity=at(35))
    if signal == 'gap':
        await monitor.pause_observations('a', at(10), None)
    else:
        await monitor.observe('a', at(10), [], full=signal == 'missing', lost=['m'])
    row = await database.minions.find_one({'_id': oid})
    assert 'presence_status' not in row
    assert sequence(database, oid) == []


@pytest.mark.asyncio
async def test_first_gap_marks_legacy_minion_unknown(database, monitor):
    oid = await init_client(database, last_activity=at(35))
    await monitor.pause_observations('a', at(40), None)
    row = await database.minions.find_one({'_id': oid})
    assert row['presence_status'] == 'unknown'


@pytest.mark.asyncio
async def test_delayed_signal_between_transport_change_and_bridge_confirmation(database, monitor, mocker):
    oid = await init_client(database)
    master = await database.master.find_one({'master_id': 'a'})
    options = {'transport': 'zeromq', 'presence_events': True, 'loop_interval': 60, 'minion_data_cache': True}
    await database['master_configurations'].insert_one(
        {
            'controller_id': master['_id'],
            'revision': 2,
            'saved_at': at(10),
            'applied_at': at(20),
            'snapshot': {'running': {'salt': options, 'bridge': {'expire': 120}}},
        }
    )
    mocker.patch.object(presence, 'utc_now', return_value=at(300))
    await monitor.observe('a', at(11), ['m'])
    row = await database.minions.find_one({'_id': oid})
    assert row['presence_status'] == 'unknown'
    assert sequence(database, oid)[0][2] is not None
    _, confirmed = await monitor.masters.observation_source('a', at(20), None)
    assert confirmed == options


@pytest.mark.asyncio
async def test_running_settings_follow_confirmation_not_save(database):
    for revision, saved, applied, running, desired in [
        (1, START, START, 60, 60),
        (2, at(20), at(30), 120, 120),
        (3, at(40), None, 120, 90),
    ]:
        await database['master_configurations'].insert_one(
            {
                'controller_id': 'controller',
                'revision': revision,
                'saved_at': saved,
                'applied_at': applied,
                'snapshot': {
                    'running': {'salt': {'loop_interval': running}},
                    'saved': {'salt': {'loop_interval': desired}},
                },
            }
        )
    await database.master.insert_one(
        {
            '_id': 'controller',
            'master_id': 'a',
            'status': 'accepted',
            'configuration': {'revision': 3, 'confirmed_at': at(50)},
        }
    )
    for second, value in [(-1, None), (0, 60), (29, 60), (30, 120), (70, 120)]:
        _, options = await presence.MasterRepository(database).observation_source('a', at(second), None)
        assert options.get('loop_interval') == value
