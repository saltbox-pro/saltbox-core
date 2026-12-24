import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.testclient import TestClient

from saltbox_core.minion_collections.exceptions import (
    InvalidParentCollectionException,
    ReferencedCollectionDeleteException,
)
from saltbox_core.minion_collections.repositories.collection import CollectionRepository
from saltbox_core.minion_collections.routers.collections import router
from saltbox_core.minion_collections.schemas.collection import CollectionCreateSchema
from saltbox_core.minion_collections.services.collection import CollectionService, get_collection_service
from saltbox_core.utilities import audit
from saltbox_sdk.fastapi_utils.middlewares import AuditContextMiddleware


@pytest_asyncio.fixture
async def api(mocked_db, mocker):
    service = CollectionService(CollectionRepository(mocked_db), mocker.Mock())
    root_id = await service.repo.create(CollectionCreateSchema(title='Root', slug='root'))
    parent_id = await service.repo.create(CollectionCreateSchema(title='Parent', slug='parent', parent_id=root_id))
    publish = mocker.patch.object(audit, 'publish')
    app = FastAPI()
    app.add_middleware(AuditContextMiddleware, service='core')
    app.include_router(router)
    app.dependency_overrides[get_collection_service] = lambda: service
    with TestClient(app, headers={'X-User-Id': 'operator', 'X-User-Email': 'user@example.org'}) as client:
        yield client, publish, str(parent_id)


def test_collection_audit_uses_saved_fields_and_stable_id(api):
    client, publish, parent_id = api
    body = {
        'title': 'Office',
        'parent_slug': 'root',
        'slug': 'ignored',
        'owner_id': 'other',
        'description': 'Old description',
        'query': {'master': 'east'},
        'order': 7,
    }
    created = client.post('/collections', json=body).json()
    collection_id = created['id']
    updated = client.put('/collections/office', json={'title': 'New name'}).json()
    move = {'target_id': collection_id, 'parent_id': parent_id, 'insert_before_id': None}
    assert client.post('/collections/move', json=move).status_code == 200
    assert client.get('/collections/office').json()['parent_id'] == parent_id
    assert client.delete('/collections/office').status_code == 204

    events = [call.args[0] for call in publish.await_args_list]
    assert [event.action for event in events] == [
        'collection.create',
        'collection.update',
        'collection.move',
        'collection.delete',
    ]
    assert all(event.resource_id == collection_id for event in events)
    assert all(event.subject_id == 'operator' and event.resource_type == 'collections' for event in events)
    create, update, moved, deleted = events
    assert create.details['slug'] == created['slug'] == 'office'
    assert create.details['owner_id'] == created['owner_id'] == 'operator'
    assert create.details['order'] == 7
    assert update.details['order'] == updated['order'] == 0
    assert update.details['description'] == updated['description'] == ''
    assert update.details['query'] == updated['query'] == {}
    assert moved.details == {**move, 'title': 'New name'}
    assert deleted.details['title'] == 'New name'
    assert deleted.resource_path == '/collections/office'

    recreated = client.post('/collections', json=body).json()
    assert recreated['slug'] == 'office'
    assert publish.await_args.args[0].resource_id == recreated['id'] != collection_id


def test_failed_update_keeps_collection_id(api):
    client, publish, parent_id = api
    with pytest.raises(InvalidParentCollectionException):
        client.put('/collections/parent', json={'title': 'Parent', 'parent_slug': 'parent'})
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.status, event.resource_id) == ('collection.update', 'failure', parent_id)
    assert event.resource_path == '/collections/parent'
    assert event.details['error_type'] == 'InvalidParentCollectionException'


def test_failed_delete_does_not_publish_success(api):
    client, publish, _ = api
    body = {'title': 'Office', 'parent_slug': 'root', 'query': {'collection': {'$in': ['parent']}}}
    assert client.post('/collections', json=body).status_code == 200
    publish.reset_mock()
    with pytest.raises(ReferencedCollectionDeleteException):
        client.delete('/collections/parent')
    publish.assert_awaited_once()
    event = publish.await_args.args[0]
    assert (event.action, event.status, event.resource_path) == ('collection.delete', 'failure', '/collections/parent')
    assert event.details == {'error_type': 'ReferencedCollectionDeleteException', 'status_code': 409}


def test_audit_failure_does_not_repeat_collection_create(api):
    client, publish, _ = api
    publish.side_effect = TimeoutError
    response = client.post('/collections', json={'title': 'Office', 'parent_slug': 'root'})
    assert response.status_code == 200
    publish.assert_awaited_once()
