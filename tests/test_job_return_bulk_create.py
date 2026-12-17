from unittest.mock import AsyncMock, Mock, patch

import pytest
from pymongo import AsyncMongoClient
from pymongo.errors import BulkWriteError
from pymongo.results import BulkWriteResult

from saltbox_core.jobs.repositories.job_return_repository import JobReturnRepository
from saltbox_core.jobs.services.job_return_service import JobReturnService
from saltbox_core.salt.exceptions import StopProcessing
from saltbox_core.salt.handlers.new_job_handler import JobNewMessageHandler
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize('outcome', ['new', 'replay', 'partial'])
async def test_new_job_keeps_existing_returns_and_notifies_new_ones(outcome):
    partial = outcome == 'partial'
    master, jid = 'master1', '20261216120500000000'
    job = Mock(id=PyObjectId(), arg=[], kwarg={}, source={'type': 'policy', 'id': str(PyObjectId())}, user=None)
    event = {'jid': jid, 'fun': 'test.ping', 'stamp': None, 'minions': ['previous', 'new'], 'missing': []}
    created = PyObjectId()
    jobs = AsyncMock()
    async with AsyncMongoClient(connect=False) as client:
        service = JobReturnService(JobReturnRepository(client.test_db, Mock()), Mock())
        handler = JobNewMessageHandler(Mock(), Mock(), jobs, service)
        with (
            patch('pymongo.asynchronous.collection.AsyncCollection.bulk_write') as write,
            patch.object(service, '_notify') as send,
        ):
            result = {'upserted': [{'index': 1, '_id': created}], 'nUpserted': 1}
            if outcome == 'replay':
                result = {'upserted': [], 'nUpserted': 0}
            if partial:
                write.side_effect = BulkWriteError({**result, 'writeErrors': [{'index': 0, 'code': 121}]})
            else:
                write.return_value = BulkWriteResult(result, acknowledged=True)
            with pytest.raises(BulkWriteError if partial else StopProcessing):
                await handler.process(Mock(), master, event, job)
            assert write.await_args.kwargs['ordered'] is False
            operations = write.await_args.args[0]
            for op, name in zip(operations, event['minions'], strict=True):
                assert op._filter == {'jid': jid, 'salt_master': master, 'minion_id': name}
                assert op._upsert and set(op._doc) == {'$setOnInsert'}
                assert op._doc['$setOnInsert']['status'] == 'waiting'
            if outcome == 'replay':
                send.assert_not_awaited()
            else:
                send.assert_awaited_once_with(obj_id=created, action='create', session=None)
            if partial:
                jobs.update.assert_not_awaited()
            else:
                jobs.update.assert_awaited_once_with(query=job.id, data={}, notify=True)
