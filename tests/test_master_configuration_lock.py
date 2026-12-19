import asyncio
import os

import pytest
from bson import ObjectId
from redis.asyncio import Redis

from saltbox_core.masters.exceptions import ConfigurationConflictException
from saltbox_core.masters.services.configuration_lock import Editor, exchange_lock


@pytest.mark.asyncio
async def test_redis_sessions_and_exchange_order(mocker):
    socket = os.getenv('TEST_REDIS_SOCKET')
    if not socket:
        pytest.skip('Requires an isolated Redis socket')
    async with Redis(unix_socket_path=socket) as redis:
        mocker.patch('saltbox_core.masters.services.configuration_lock.get_redis_now', return_value=redis)
        oid = ObjectId()
        first = Editor(oid, 'one')
        await first.acquire()
        assert 59 <= await redis.ttl(first.lock.name) <= 60
        for user in ['one', 'two']:
            with pytest.raises(ConfigurationConflictException):
                await Editor(oid, user).acquire()
        with pytest.raises(ConfigurationConflictException):
            await Editor(oid, 'two', first.session_id).renew()
        await redis.expire(first.lock.name, 30)
        await Editor(oid, 'one', first.session_id).renew()
        assert await redis.ttl(first.lock.name) >= 59
        await redis.pexpire(first.lock.name, 1)
        await asyncio.sleep(0.01)
        second = Editor(oid, 'two')
        await second.acquire()
        await first.release()
        assert await second.lock.owned()
        await second.release()
        order = []

        async def submit():
            async with exchange_lock(oid):
                order.append('save')

        async with exchange_lock(oid):
            task = asyncio.create_task(submit())
            await asyncio.sleep(0.02)
            async with exchange_lock(ObjectId()):
                order.append('other')
            order.append('refresh')
        await task
        assert order == ['other', 'refresh', 'save']
