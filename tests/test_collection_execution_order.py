import json

import pytest
from pymongo import AsyncMongoClient
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import WatchError

from saltbox_core.minion_collections.repositories.collection import CollectionRepository
from saltbox_core.minion_collections.services.collection import CollectionService
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.utilities.helpers import utc_now

pytestmark = pytest.mark.asyncio


@pytest.fixture
def redis(mocker):
    client = mocker.MagicMock()
    client.get = mocker.AsyncMock(return_value=None)
    pipe = client.pipeline.return_value
    pipe.__aenter__.return_value = pipe
    pipe.watch = mocker.AsyncMock()
    pipe.get = mocker.AsyncMock(return_value=None)
    pipe.execute = mocker.AsyncMock()
    return client


async def test_order_and_cache(mocked_db, mocker, redis):
    root, linux, servers, ubuntu = [PyObjectId() for _ in range(4)]
    service = CollectionService(CollectionRepository(mocked_db), redis)
    now = utc_now()
    for key, parent in [(ubuntu, linux), (servers, root), (root, None), (linux, root)]:
        await mocked_db['minion_collections'].insert_one({'_id': key, 'parent_id': parent, 'order': 1, 'created': now})
    expected = {root: 0, linux: 1, servers: 2, ubuntu: 3}
    loader = mocker.spy(service.repo, 'get_tree')
    assert await service.get_execution_order() == expected
    pipe = redis.pipeline.return_value
    key, ttl, payload = pipe.setex.call_args.args
    assert ttl == 60 and json.loads(payload) == {str(k): v for k, v in expected.items()}
    redis.get.return_value = payload
    assert await service.get_execution_order() == expected
    assert loader.await_count == 1
    redis.get.side_effect = RedisConnectionError()
    assert await service.get_execution_order() == expected
    assert loader.await_count == 2


async def test_invalidation_during_fill(mocked_db, mocker, redis):
    service = CollectionService(CollectionRepository(mocked_db), redis)
    first, second = PyObjectId(), PyObjectId()
    loader = mocker.patch.object(service, '_load_execution_order', side_effect=[{first: 0}, {second: 0}])
    pipe = redis.pipeline.return_value
    pipe.execute.side_effect = WatchError()
    assert await service.get_execution_order() == {second: 0}
    assert loader.await_count == 2
    pipe.watch.assert_awaited_once()


async def test_bypass_uses_fresh_order_without_accessing_redis(mocked_db, mocker, redis):
    service = CollectionService(CollectionRepository(mocked_db), redis)
    fresh = {PyObjectId(): 0}
    mocker.patch.object(service, '_load_execution_order', return_value=fresh)
    assert await service.get_execution_order(use_cache=False) == fresh
    redis.get.assert_not_awaited()
    redis.pipeline.assert_not_called()


@pytest.mark.parametrize('rollback', [False, True])
async def test_order_invalidated_only_after_commit(mocked_db, mocker, redis, rollback):
    service = CollectionService(CollectionRepository(mocked_db), redis)
    pipe = redis.pipeline.return_value
    async with AsyncMongoClient(connect=False) as client:
        mocker.patch('saltbox_sdk.db.mongo.config._get_mongo_client', return_value=client)
        try:
            async with get_mongo_session_with_transaction() as session:
                service._invalidate_order_on_commit(session)
                pipe.execute.assert_not_awaited()
                if rollback:
                    raise RuntimeError('rollback')
        except RuntimeError as exc:
            assert rollback and str(exc) == 'rollback'

    if rollback:
        pipe.execute.assert_not_awaited()
    else:
        pipe.delete.assert_called_once_with('cache:collections:execution_order')
        pipe.execute.assert_awaited_once()
