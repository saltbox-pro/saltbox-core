import asyncio
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from taskiq.exceptions import SendTaskError

pytestmark = pytest.mark.asyncio


async def test_send_failure_leaves_the_queue_untouched(mocker):
    from saltbox_core.salt import buffer_manager

    redis = mocker.AsyncMock()
    lock = mocker.AsyncMock()
    mocker.patch.object(buffer_manager, 'batch_lock', return_value=lock)
    send = mocker.patch.object(buffer_manager.process_salt_batch, 'kiq', side_effect=SendTaskError())
    await buffer_manager.SaltBufferManager().dispatch(redis, 'salt-events:a:to_process', 'generation')
    send.assert_awaited_once()
    redis.lpop.assert_not_awaited()
    redis.lpush.assert_not_awaited()
    lock.release.assert_awaited_once()


async def test_startup_dispatches_only_after_recovery_and_registration(mocker):
    from saltbox_core.monitoring.tiq_tasks import dispatch_controller_checks
    from saltbox_core.salt import buffer_manager

    manager = buffer_manager.SaltBufferManager()
    redis = manager.redis = mocker.AsyncMock()
    guard, member = mocker.AsyncMock(), mocker.AsyncMock()
    redis.lock = mocker.Mock(side_effect=[guard, member])
    redis.keys.return_value = []
    recover = mocker.patch.object(manager, 'recover')

    async def dispatch():
        recover.assert_awaited_once_with()
        member.acquire.assert_awaited_once()

    send = mocker.patch.object(dispatch_controller_checks, 'kiq', side_effect=dispatch)
    mocker.patch.object(buffer_manager.asyncio, 'sleep', side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await manager.run()

    send.assert_awaited_once()
    recover.assert_has_awaits([mocker.call(), mocker.call(stopping=True)])
    redis.rename.assert_not_awaited()


async def test_buffered_events_use_receipt_time_and_skip_change_and_presence_retries(mocker):
    from saltbox_core.salt.events_handler import SaltEventsHandler

    receiver = object.__new__(SaltEventsHandler)
    receiver.redis = mocker.AsyncMock()
    handler = mocker.AsyncMock()
    receiver.salt_handlers = [handler]
    job = {'master_id': 'a', 'tag': 'salt/job/1/ret/m', 'data': {}}
    present = {**job, 'tag': 'salt/presence/present'}
    for event in [
        {**job, 'tag': []},
        {**job, 'retries': 'invalid'},
        {**job, 'tag': 'salt/presence/change'},
        present,
        {**present, 'retries': 1},
        {**job, 'buffered': True},
        {**job, 'retries': 1},
    ]:
        await receiver.process_buffered('a', json.dumps(event).encode())
    calls = [call.kwargs for call in handler.handle.await_args_list]
    assert [call['tag'] for call in calls] == [present['tag'], job['tag'], job['tag']]
    assert all(call['data']['_observed_at'].tzinfo == UTC for call in calls[:2])
    assert calls[2]['data']['_observed_at'] is None


async def test_only_job_failures_go_back_to_redis(mocker):
    from saltbox_core.salt.events_handler import SaltEventsHandler

    receiver = object.__new__(SaltEventsHandler)
    receiver.redis = mocker.AsyncMock()
    handler = mocker.AsyncMock()
    receiver.salt_handlers = [handler]
    handler.handle.side_effect = ValueError
    log = mocker.patch('saltbox_core.salt.events_handler.logger.error')
    for tag in ['salt/presence/change', 'salt/presence/present']:
        await receiver.process_event('a', tag, {'present': ['private']}, 0, observed_at=datetime.now(UTC))
    assert handler.handle.await_count == 1 and log.call_count == 1
    assert 'private' not in str(log.call_args)
    receiver.redis.rpush.assert_not_awaited()
    await receiver.process_event('a', 'salt/job/1/ret/m', {}, 0)
    receiver.redis.rpush.assert_awaited_once()


async def test_batches_are_serialized_per_controller_and_stale_jobs_survive(mocker):
    from saltbox_core.salt import buffer_manager, tiq_tasks

    socket = os.getenv('TEST_REDIS_SOCKET')
    if not socket:
        pytest.skip('Requires an isolated Redis socket')
    async with Redis(unix_socket_path=socket) as redis:
        generation = uuid4().hex
        master = uuid4().hex
        key = f'salt-events:{master}:to_process'
        member = f'lock:salt-buffer:member:{generation}:test'
        await redis.set(member, 'alive', ex=60)
        manager = buffer_manager.SaltBufferManager()
        worker = tiq_tasks.process_salt_batch
        send = mocker.patch.object(worker, 'kiq')
        receiver = tiq_tasks.salt_events_handler
        mocker.patch.object(receiver, 'redis', redis)
        handler = mocker.AsyncMock()
        mocker.patch.object(receiver, 'salt_handlers', [handler])
        present = json.dumps({'master_id': master, 'tag': 'salt/presence/present', 'data': {'present': ['one']}})
        job = json.dumps({'master_id': master, 'tag': 'salt/job/1/ret/m', 'data': {}})
        await redis.rpush(key, present)
        await manager.dispatch(redis, key, generation)
        await manager.dispatch(redis, key, generation)
        send.assert_awaited_once()
        assert await redis.llen(key) == 1
        await worker(*send.await_args.args)
        assert handler.handle.await_args.kwargs['data']['_observed_at'].tzinfo == UTC
        await redis.rpush(key, present, job)
        await manager.dispatch(redis, key, generation)
        assert send.await_count == 2
        await redis.delete(member)
        await worker(*send.await_args.args)
        assert handler.handle.await_count == 1
        assert await redis.llen(key) == 2
        # The next generation reads the backlog in order, including the job result.
        await redis.set(f'lock:salt-buffer:member:next:{master}', 'alive', ex=60)
        await manager.dispatch(redis, key, 'next')
        await worker(*send.await_args.args)
        assert handler.handle.await_count == 3
        assert handler.handle.await_args.kwargs['tag'] == 'salt/job/1/ret/m'
        assert await redis.llen(key) == 0
        assert not await tiq_tasks.batch_lock(redis, master).locked()


async def test_large_returns_do_not_block_later_presence(mocker):
    from saltbox_core.salt import buffer_manager, tiq_tasks

    socket = os.getenv('TEST_REDIS_SOCKET')
    if not socket:
        pytest.skip('Requires an isolated Redis socket')
    async with Redis(unix_socket_path=socket) as redis:
        master, generation = uuid4().hex, uuid4().hex
        key = f'salt-events:{master}:to_process'
        await redis.set(f'lock:salt-buffer:member:{generation}:test', 'alive', ex=60)
        receiver = tiq_tasks.salt_events_handler
        mocker.patch.object(receiver, 'redis', redis)
        received = []

        async def record(name, tag, data, retries, *, observed_at):
            assert name == master and observed_at.tzinfo == UTC
            received.append(tag)

        mocker.patch.object(receiver, 'process_event', record)
        job = 'salt/job/20261218100000000000/ret/'
        tags = [job + str(i) for i in range(90)] + ['salt/presence/present']
        for tag in tags:
            data = {'return': 'x' * (200 * 1024)} if tag.startswith(job) else {'present': ['0']}
            await redis.rpush(key, json.dumps({'master_id': master, 'tag': tag, 'data': data}))
        await redis.expire(key, 120)

        async def deliver(message):
            # RabbitMQ in Compose rejects messages over 16 MiB.
            assert len(message.message) <= 16 * 1024**2
            task = tiq_tasks.broker.formatter.loads(message.message)
            await tiq_tasks.process_salt_batch(*task.args, **task.kwargs)

        mocker.patch.object(tiq_tasks.broker, 'kick', deliver)
        manager = buffer_manager.SaltBufferManager()
        for _ in range(3):
            if not await redis.llen(key):
                break
            await manager.dispatch(redis, key, generation)
        assert received == tags
        assert await redis.llen(key) == 0


async def test_worker_failure_keeps_unfinished_head_and_later_events(mocker):
    from saltbox_core.salt import tiq_tasks

    redis = mocker.AsyncMock()
    redis.llen.return_value = 3
    redis.lindex.side_effect = [b'first', b'second', b'third']
    mocker.patch.object(tiq_tasks.salt_events_handler, 'redis', redis)
    process = mocker.patch.object(tiq_tasks.salt_events_handler, 'process_buffered', side_effect=[None, OSError])
    with pytest.raises(OSError):
        await tiq_tasks.drain_buffer('a', mocker.AsyncMock())
    assert process.await_count == 2
    redis.lpop.assert_awaited_once_with('salt-events:a:to_process')


async def test_pre_upgrade_task_keeps_job_returns_without_recording_presence(mocker):
    from saltbox_core.salt import tiq_tasks

    handler = mocker.AsyncMock()
    mocker.patch.object(tiq_tasks.salt_events_handler, 'salt_handlers', [handler])
    for tag in ['salt/presence/present', 'salt/job/1/ret/m']:
        await tiq_tasks.process_salt_event_task('a', tag, {}, 0)
    handler.handle.assert_awaited_once()
    assert handler.handle.await_args.kwargs['tag'] == 'salt/job/1/ret/m'
    assert handler.handle.await_args.kwargs['data']['_observed_at'] is None


async def test_expired_worker_cannot_consume_the_next_workers_event(mocker):
    from redis.exceptions import LockNotOwnedError

    from saltbox_core.salt import tiq_tasks

    redis = mocker.AsyncMock()
    redis.llen.return_value = 2
    mocker.patch.object(tiq_tasks.salt_events_handler, 'redis', redis)
    mocker.patch.object(tiq_tasks.salt_events_handler, 'process_buffered')
    lock = mocker.AsyncMock()
    lock.reacquire.side_effect = LockNotOwnedError
    with pytest.raises(LockNotOwnedError):
        await tiq_tasks.drain_buffer('a', lock)
    redis.lpop.assert_not_awaited()
