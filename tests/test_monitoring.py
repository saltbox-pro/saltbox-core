from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from saltbox_core.monitoring import controllers, presence
from saltbox_core.monitoring.controllers import decide, missed_at
from saltbox_core.monitoring.periods import Window, history_window, timeline
from saltbox_core.monitoring.presence import Observation, observation_policy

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
    pending, events = row.observe(at(60), False, at(210))
    assert not events and pending.lost == at(60)
    pending, events = pending.observe(at(62), False, at(212))
    assert not events and pending.lost == at(60)
    returned, events = pending.observe(at(68), True, at(212))
    assert not events and returned.lost is None
    assert returned.observe(at(60), False, None) == (returned, [])
    assert returned.observe(at(68), True, None) == (returned, [])
    offline, events = pending.advance(at(75))
    assert events == [('offline', at(60))]
    assert offline.advance(at(100))[1] == []
    returned, events = pending.observe(at(77), True, at(230))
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
    with pytest.raises(HTTPException) as exc:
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


@pytest.mark.asyncio
async def test_empty_list_response_duplicate_and_pause(database):
    options = {'transport': 'zeromq', 'presence_events': True, 'loop_interval': 120, 'minion_data_cache': True}
    config = {'confirmed_at': START, 'snapshot': {'running': {'salt': options}}}
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted', 'configuration': config})
    for name in ['a', 'b']:
        await database.minions.insert_one({'master': name, 'minion_id': 'same'})
    for _ in range(2):
        await presence.observe(database, 'a', at(1.123456), ['same'], full=True)
    await presence.observe(database, 'a', at(10), [], full=True)
    await presence.observe(database, 'a', at(15), ['same'], response=True)
    await presence.observe(database, 'a', at(12), [], lost=['same'])
    row = await database.minions.find_one({'master': 'a'})
    assert presence.Observation.read(row) == Observation('online', at(15), expires=at(310))
    assert 'presence_status' not in await database.minions.find_one({'master': 'b'})
    await presence.observe(database, 'a', at(20), [], lost=['same'])
    await presence.pause_observations(database, 'a', at(25), None)
    periods = list(database['availability_periods'].collection.find())
    assert len(periods) == 1
    assert periods[0]['status'] == 'online'
    assert periods[0]['ended_at'].replace(tzinfo=UTC) == at(25)
    row = await database.minions.find_one({'master': 'a'})
    assert presence.Observation.read(row) == Observation('unknown', at(25))


@pytest.mark.asyncio
async def test_concurrent_ping_and_late_result(database, mocker):
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted'})

    async def reject_during_ping(name):
        assert await controllers.check_one(database, name, manual=True) == 'pending'
        await database.master.update_one({'master_id': name}, {'$set': {'status': 'rejected', 'ping_token': None}})
        return 'succeed'

    ping = mocker.patch.object(controllers, 'ping', side_effect=reject_during_ping)
    assert await controllers.check_one(database, 'a', manual=False) == 'unknown'
    ping.assert_awaited_once()
    assert await database['availability_periods'].count_documents({}) == 0


def test_future_window_and_server_cutoff(mocker):
    mocker.patch('saltbox_core.monitoring.periods.utc_now', return_value=at(10))
    assert history_window(START, at(20)).end == at(10)
    with pytest.raises(HTTPException):
        history_window(at(11), at(20))


@pytest.mark.asyncio
@pytest.mark.parametrize('order', ['AB', 'BA'])
@pytest.mark.parametrize('reason', ['lost', 'expiry', 'exact_expiry'])
async def test_batch_closes_previous_period_before_opening_return(database, order, reason):
    options = {'transport': 'zeromq', 'presence_events': True, 'loop_interval': 8, 'minion_data_cache': True}
    config = {'confirmed_at': START, 'snapshot': {'running': {'salt': options}}}
    await database.master.insert_one({'master_id': 'a', 'status': 'accepted', 'configuration': config})
    for name in order:
        await database.minions.insert_one({'master': 'a', 'minion_id': name})

    await presence.observe(database, 'a', at(25), ['B'])
    if reason == 'lost':
        await presence.observe(database, 'a', at(26), [], lost=['B'])
    returned = at(45 if reason == 'exact_expiry' else 46)
    await presence.observe(database, 'a', returned, ['A', 'B'], full=True)
    await presence.observe(database, 'a', returned, ['A', 'B'], full=True)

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
