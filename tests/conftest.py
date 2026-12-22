import mongomock
import pytest

from saltbox_core.masters.repositories.master_repository import get_master_repository
from saltbox_core.minion_collections.repositories.collection import CollectionRepository
from saltbox_core.minion_collections.services.collection import CollectionService
from saltbox_core.monitoring.services.presence import build_presence_service
from saltbox_core.tasks.repositories.policy.minion import PolicyMinionRepository
from saltbox_core.tasks.repositories.policy.policy import PolicyRepository
from saltbox_core.tasks.repositories.task.minion import TaskMinionRepository
from saltbox_core.tasks.repositories.task.task import TaskRepository
from saltbox_core.tasks.services.policy.minion import PolicyMinionService
from saltbox_core.tasks.services.task.minion import TaskMinionService


def _project(doc, projection):
    result = {}
    for key in projection:
        *parents, field = key.split('.')
        source = doc
        target = result
        for parent in parents:
            if not isinstance(source, dict) or parent not in source:
                break
            source = source[parent]
            target = target.setdefault(parent, {})
        else:
            if isinstance(source, dict) and field in source:
                target[field] = source[field]

    return result


class AsyncMockCollection:
    """Asynchronous wrapper for mongomock collection"""

    def __init__(self, collection, mocker):
        self.collection = collection
        self.write_concern = collection.write_concern
        self._inserted_docs = {}  # for storing inserted documents
        self.mocker = mocker

    async def insert_one(self, document, session=None):
        # Check if the document already exists in the collection
        if 'slug' in document and any(doc.get('slug') == document['slug'] for doc in self._inserted_docs.values()):
            from pymongo.errors import DuplicateKeyError as MongoDuplicateKeyError

            raise MongoDuplicateKeyError('Duplicate slug')

        result = self.collection.insert_one(document)
        # Save the inserted document in the mock
        self._inserted_docs[result.inserted_id] = document
        return self.mocker.MagicMock(inserted_id=result.inserted_id)

    async def insert_many(self, documents, ordered=True, session=None):
        inserted_ids = []
        for document in documents:
            result = await self.insert_one(document, session=session)
            inserted_ids.append(result.inserted_id)

        return self.mocker.MagicMock(inserted_ids=inserted_ids)

    def find(self, filter=None, projection=None, limit=0, skip=0, sort=None, session=None):
        """Эмуляция метода find"""
        cursor_results = []

        if projection and any(isinstance(v, dict) and '$slice' in v for v in projection.values()):
            cursor_results = list(self.collection.find(filter, projection, sort=sort, limit=limit, skip=skip))
        elif filter and '_id' in filter and not isinstance(filter['_id'], dict):
            # If the filter contains an _id, we check if it exists in the inserted documents
            doc_id = filter['_id']
            if doc_id in self._inserted_docs:
                cursor_results = [{'_id': doc_id, **self._inserted_docs[doc_id]}]
        else:
            # Real MongoDB sorts on the full document before projecting, so fetch
            # unprojected documents here and apply the projection only at the end.
            cursor_results = list(self.collection.find(filter=filter))
            if sort:
                for field, direction in reversed(sort):
                    cursor_results.sort(key=lambda x: x.get(field), reverse=(direction == -1))
            if skip > 0:
                cursor_results = cursor_results[skip:]
            if limit > 0:
                cursor_results = cursor_results[:limit]
            if projection:
                cursor_results = [_project(doc, projection) for doc in cursor_results]

        mock_cursor = self.mocker.MagicMock()
        mock_cursor.to_list = self.mocker.AsyncMock(return_value=cursor_results)
        mock_cursor.__aiter__.return_value = cursor_results
        return mock_cursor

    async def aggregate(self, pipeline, session=None):
        documents = list(self.collection.find())
        for stage in pipeline:
            if '$lookup' in stage:
                lookup = stage['$lookup']
                foreign = self.collection.database[lookup['from']]
                for document in documents:
                    value = document
                    for field in lookup['localField'].split('.'):
                        value = value[field]
                    query = {lookup['foreignField']: value}
                    document[lookup['as']] = list(foreign.aggregate([{'$match': query}, *lookup.get('pipeline', [])]))
            elif '$unset' in stage:
                for document in documents:
                    for field in stage['$unset']:
                        document.pop(field, None)
            else:
                temporary = mongomock.MongoClient().db.pipeline
                if documents:
                    temporary.insert_many(documents)
                documents = list(temporary.aggregate([stage]))
        cursor = self.mocker.MagicMock()
        cursor.to_list = self.mocker.AsyncMock(return_value=documents)
        cursor.__aiter__.return_value = documents
        return cursor

    async def count_documents(self, filter, limit=0, session=None):
        return self.collection.count_documents(filter)

    async def update_one(self, filter, update, upsert=False, array_filters=None, session=None):
        """Эмуляция метода update_one"""
        # Проверяем, если в фильтре есть _id
        if '_id' in filter:
            doc_id = filter['_id']
            if doc_id in self._inserted_docs:
                # Обновляем документ в нашем внутреннем хранилище
                if '$set' in update:
                    for key, value in update['$set'].items():
                        self._inserted_docs[doc_id][key] = value

                # Обновляем документ в mongomock
                result = self.collection.update_one(filter, update, upsert=upsert, array_filters=array_filters)
                return self.mocker.MagicMock(modified_count=result.modified_count, matched_count=result.matched_count)

        # Если не нашли документ по _id, пробуем обновить через mongomock
        result = self.collection.update_one(filter, update, upsert=upsert, array_filters=array_filters)
        return self.mocker.MagicMock(modified_count=result.modified_count, matched_count=result.matched_count)

    async def update_many(self, filter, update, upsert=False, session=None):
        """Эмуляция метода update_many"""
        result = self.collection.update_many(filter, update, upsert=upsert)
        return self.mocker.MagicMock(modified_count=result.modified_count, matched_count=result.matched_count)

    async def find_one(self, filter=None, projection=None, session=None, sort=None):
        """Эмуляция метода find_one"""
        return self.collection.find_one(filter=filter, projection=projection, sort=sort)

    # TODO @: check and fix this
    async def find_one_and_update(
        self, filter, update, upsert=False, return_document=None, session=None, projection=None
    ):
        """Эмуляция метода find_one_and_update"""
        if projection == {'size': {'$bsonSize': '$$ROOT'}}:
            # mongomock does not support aggregation expressions in this projection.
            from bson import encode

            # find_one_and_update also drops the positional subquery in mongomock.
            if not self.collection.update_one(filter, update).matched_count:
                return None
            row = self.collection.find_one({'_id': filter['_id']})
            return {'_id': row['_id'], 'size': len(encode(row))}
        # Проверяем, если в фильтре есть _id
        if '_id' in filter:
            doc_id = filter['_id']
            if doc_id in self._inserted_docs:
                # Обновляем документ в нашем внутреннем хранилище
                if '$set' in update:
                    for key, value in update['$set'].items():
                        self._inserted_docs[doc_id][key] = value

                # Обновляем документ в mongomock
                result = self.collection.find_one_and_update(
                    filter, update, upsert=upsert, return_document=return_document, projection=projection
                )
                return result
                # return self.mocker.MagicMock(modified_count=result)

        # Если не нашли документ по _id, пробуем обновить через mongomock
        result = self.collection.find_one_and_update(
            filter, update, upsert=upsert, return_document=return_document, projection=projection
        )
        # Обновляем документ во внутреннем хранилище из mongomock
        if result and result.get('_id') in self._inserted_docs:
            self._inserted_docs[result['_id']] = self.collection.find_one({'_id': result['_id']})
        return result
        # return self.mocker.MagicMock(modified_count=result)

    async def delete_one(self, filter, session=None):
        """Эмуляция метода delete_one"""
        # Если в фильтре есть _id
        if '_id' in filter:
            doc_id = filter['_id']
            if doc_id in self._inserted_docs:
                # Удаляем документ из нашего внутреннего хранилища
                del self._inserted_docs[doc_id]
                # Удаляем документ из mongomock
                result = self.collection.delete_one(filter)
                return self.mocker.MagicMock(deleted_count=result.deleted_count)

        # Если не нашли документ по _id, пробуем удалить через mongomock
        result = self.collection.delete_one(filter)
        return self.mocker.MagicMock(deleted_count=result.deleted_count)

    async def bulk_write(self, requests, session=None, ordered=True):
        from pymongo import UpdateOne

        if not all(isinstance(request, UpdateOne) for request in requests):
            return self.collection.bulk_write(requests, ordered=ordered)
        for request in requests:
            await self.update_one(request._filter, request._doc, session=session)
        return self.mocker.MagicMock(modified_count=len(requests))

    async def delete_many(self, filter, session=None):
        """Эмуляция метода delete_many"""
        # Удаляем из нашего внутреннего хранилища документы, которые mongomock находит по фильтру
        for doc in self.collection.find(filter=filter, projection={'_id': 1}):
            self._inserted_docs.pop(doc['_id'], None)

        # Удаляем документы из mongomock
        result = self.collection.delete_many(filter)
        return self.mocker.MagicMock(deleted_count=result.deleted_count)


class AsyncMockDatabase:
    """Asynchronous wrapper for mongomock database"""

    def __init__(self, mocker):
        self.client = mongomock.MongoClient()
        self.db = self.client.test_db
        self.collections = {}
        self.mocker = mocker

    def __getitem__(self, collection_name):
        if collection_name not in self.collections:
            self.collections[collection_name] = AsyncMockCollection(self.db[collection_name], self.mocker)
        return self.collections[collection_name]


class MockSession:
    """Mongo client session stub, transactions are not emulated"""

    in_transaction = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def start_transaction(self, **kwargs):
        return self


@pytest.fixture(autouse=True)
def mocked_mongo_client(mocker):
    """Fixture for mocking MongoDB client used by `get_mongo_session_with_transaction`."""
    client = mocker.MagicMock()
    client.start_session = MockSession

    return mocker.patch('saltbox_sdk.db.mongo.config._get_mongo_client', return_value=client)


@pytest.fixture
def mocked_db(mocker):
    """Fixture for mocking MongoDB database using mongomock.
    This fixture creates an instance of AsyncMockDatabase and
    returns it for use in tests.
    """
    return AsyncMockDatabase(mocker)


@pytest.fixture
def presence_service(mocked_db):
    return build_presence_service(mocked_db, get_master_repository(mocked_db))


@pytest.fixture
def task_minion_service(mocked_db, mocker):
    return TaskMinionService(TaskMinionRepository(mocked_db), mocker.MagicMock(), TaskRepository(mocked_db))


@pytest.fixture
def policy_minion_service(mocked_db, mocker):
    rdb = mocker.MagicMock()
    return PolicyMinionService(
        PolicyMinionRepository(mocked_db),
        rdb,
        PolicyRepository(mocked_db),
        CollectionService(CollectionRepository(mocked_db), rdb),
    )
