from datetime import UTC, datetime

import pytest
from pymongo.errors import DuplicateKeyError as MongoDuplicateKeyError

from saltbox_core.minion_collections.exceptions import MinionHasBeenActiveException
from saltbox_core.minion_collections.repositories.collection import CollectionRepository
from saltbox_core.minion_collections.repositories.extra_data import ExtraDataRepository
from saltbox_core.minion_collections.repositories.extra_data_category import ExtraDataCategoryRepository
from saltbox_core.minion_collections.repositories.minion import MinionRepository
from saltbox_core.minion_collections.services.minion import get_minion_service
from saltbox_sdk.exceptions import DuplicateKeyException, ObjectNotFoundException

pytestmark = pytest.mark.asyncio


@pytest.fixture
def minion_service(mocked_db):
    category_repo = ExtraDataCategoryRepository(mocked_db)
    extra_data_repo = ExtraDataRepository(mocked_db, extra_data_category_repository=category_repo)

    return get_minion_service(
        MinionRepository(
            mocked_db, extra_data_repository=extra_data_repo, collection_repository=CollectionRepository(mocked_db)
        )
    )


@pytest.fixture
def collection(mocker):
    return mocker.MagicMock(full_query={'master': 'master1'})


async def _create_minion(mocked_db, minion_id, *, master='master1', last_activity=None, grains=None):
    result = await mocked_db['minions'].insert_one(
        {'minion_id': minion_id, 'master': master, 'grains': grains or {}, 'last_activity': last_activity}
    )
    return result.inserted_id


def _minion(mocked_db, minion_id):
    return mocked_db['minions'].collection.find_one({'_id': minion_id})


async def test_update_never_active(minion_service, collection, mocked_db):
    minion_id = await _create_minion(mocked_db, 'phantom')

    await minion_service.update_never_active(minion_id, collection, {'minion_id': 'renamed', 'master': 'master2'})

    minion = _minion(mocked_db, minion_id)
    assert (minion['minion_id'], minion['master']) == ('renamed', 'master2')


@pytest.mark.parametrize(
    'minion_fields',
    [{'last_activity': datetime.now(UTC)}, {'grains': {'id': 'phantom'}}],
)
async def test_update_active_minion(minion_service, collection, mocked_db, minion_fields):
    minion_id = await _create_minion(mocked_db, 'phantom', **minion_fields)

    with pytest.raises(MinionHasBeenActiveException):
        await minion_service.update_never_active(minion_id, collection, {'minion_id': 'renamed'})

    assert _minion(mocked_db, minion_id)['minion_id'] == 'phantom'


async def test_update_minion_outside_collection(minion_service, collection, mocked_db):
    minion_id = await _create_minion(mocked_db, 'phantom', master='master2')

    with pytest.raises(ObjectNotFoundException):
        await minion_service.update_never_active(minion_id, collection, {'minion_id': 'renamed'})


async def test_update_duplicate_minion(minion_service, collection, mocked_db, mocker):
    minion_id = await _create_minion(mocked_db, 'phantom')
    error = MongoDuplicateKeyError('duplicate', details={'keyValue': {'minion_id': 'real', 'master': 'master1'}})
    mocker.patch.object(mocked_db['minions'], 'find_one_and_update', mocker.AsyncMock(side_effect=error))

    with pytest.raises(DuplicateKeyException):
        await minion_service.update_never_active(minion_id, collection, {'minion_id': 'real'})


async def test_process_grains_sets_last_activity(minion_service, mocked_db):
    existing_id = await _create_minion(mocked_db, 'existing')

    await minion_service.process_grains('master1', 'existing', {'id': 'existing'})
    await minion_service.process_grains('master1', 'new', {'id': 'new'})

    assert _minion(mocked_db, existing_id)['last_activity'] is not None
    assert mocked_db['minions'].collection.find_one({'minion_id': 'new'})['last_activity'] is not None


async def test_grains_keep_latest_event_within_registration(minion_service, mocked_db):
    oid = await _create_minion(mocked_db, 'existing')
    latest = datetime(2026, 1, 1, 10, 5, tzinfo=UTC)
    earlier = latest.replace(minute=0)

    await minion_service.process_grains('master1', 'existing', {'os': 'Debian 13'}, stamp=latest)
    await minion_service.process_grains('master1', 'existing', {'os': 'Debian 12'}, stamp=earlier)
    assert _minion(mocked_db, oid)['grains']['os'] == 'Debian 13'

    await minion_service.process_grains('master1', 'existing', {'os': 'Debian 14'}, stamp=latest.replace(minute=6))
    assert _minion(mocked_db, oid)['grains']['os'] == 'Debian 14'


async def test_delayed_grains_are_bound_to_the_registration(minion_service, mocked_db):
    old = datetime(2026, 1, 1, tzinfo=UTC)
    registration = datetime(2026, 1, 2, tzinfo=UTC)
    created = datetime(2026, 1, 3, tzinfo=UTC)
    await minion_service.process_grains('master1', 'same', {'os': 'old'}, stamp=old)
    assert not await mocked_db['minions'].find_one({'minion_id': 'same'})

    oid = await _create_minion(mocked_db, 'same', grains={'os': 'new'})
    await mocked_db['minions'].update_one({'_id': oid}, {'$set': {'created': created}})
    await minion_service.process_grains('master1', 'same', {'os': 'old'}, stamp=old)
    assert _minion(mocked_db, oid)['grains']['os'] == 'new'
    await mocked_db['minions'].update_one({'_id': oid}, {'$set': {'presence_registration': registration}})
    await minion_service.process_grains('master1', 'same', {'os': 'old'}, stamp=old)
    assert _minion(mocked_db, oid)['grains']['os'] == 'new'

    await minion_service.process_grains('master1', 'same', {'os': 'current'}, stamp=registration)
    assert _minion(mocked_db, oid)['grains']['os'] == 'current'
    assert _minion(mocked_db, oid)['last_activity'] is None


@pytest.mark.parametrize(('gateway', 'address'), [(False, None), (True, None), ('192.0.2.1', '192.0.2.1')])
async def test_job_grains_accept_gateway_flags_without_changing_raw_return(minion_service, mocked_db, gateway, address):
    oid = await _create_minion(mocked_db, 'existing')
    grains = {'id': 'existing', 'ip4_gw': gateway, 'ip_gw': bool(gateway)}

    await minion_service.process_grains('master1', 'existing', grains, stamp=datetime.now(UTC))

    row = _minion(mocked_db, oid)
    assert row['grains']['ip4_gw'] == address
    assert row['grains']['ip_gw'] is bool(gateway)
    assert row['last_activity'] is None
    assert grains['ip4_gw'] == gateway
