import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import pytest
from bson import BSON, ObjectId
from pydantic import ValidationError

from saltbox_core.configuration_boxes.schemas.file import FileModel
from saltbox_core.configuration_boxes.schemas.revision import RevisionModel, RevisionViewSchema
from saltbox_core.configuration_boxes.schemas.source import SourceModel
from saltbox_sdk.db.mongo.schemas_base import PyObjectId

NOW = datetime(2026, 12, 18, 12, 30, tzinfo=UTC)


@pytest.fixture
def source():
    return {
        '_id': ObjectId(),
        'created': NOW,
        'modified': NOW,
        'title': 'Источник',
        'file_set_id': ObjectId(),
    }


@pytest.fixture
def file(source):
    return {
        '_id': ObjectId(),
        'created': NOW,
        'modified': NOW,
        'source_id': source['_id'],
        'file_set_id': source['file_set_id'],
        'content_id': ObjectId(),
        'path': 'demo/empty.bin',
        'sha256': sha256(b'').hexdigest(),
        'size': 0,
    }


def test_source_starts_at_version_zero(source):
    model = SourceModel.model_validate(source)

    assert model.version == 0
    assert 'lock' not in model.model_dump()
    assert model.description is None


def test_source_round_trips_through_bson(source):
    source.update(description='Описание', version=3, modified=NOW + timedelta(minutes=1))
    model = SourceModel.model_validate(BSON.encode(source).decode())

    assert isinstance(model.id, PyObjectId)
    assert {'_id': model.id, **model.model_dump(exclude={'id'})} == source


@pytest.mark.parametrize(
    ('field', 'value'),
    [('title', ''), ('title', '  '), ('file_set_id', 'bad-id'), ('version', -1), ('version', True)],
)
def test_invalid_source_fields(source, field, value):
    with pytest.raises(ValidationError) as error:
        SourceModel.model_validate({**source, field: value})
    assert error.value.errors()[0]['loc'] == (field,)


def test_source_ignores_legacy_lock(source):
    model = SourceModel.model_validate({**source, 'lock': {'owner_id': 'former editor'}})
    assert 'lock' not in model.model_dump()


def test_empty_attachment_has_no_metadata(file):
    model = FileModel.model_validate(file)

    assert model.size == 0
    assert model.meta is None


def test_template_preserves_metadata_and_object_ids_in_bson(file):
    meta = {
        'fun': 'grains.items',
        'json_schema': {'type': 'object'},
        'ui_schema': {'custom': [None, False, 2]},
        'extension': {'label': 'Данные клиента'},
    }
    content = json.dumps(meta, ensure_ascii=False).encode()
    file.update(path='demo/grains.box.json', meta=meta, size=len(content), sha256=sha256(content).hexdigest())
    model = FileModel.model_validate(file)
    stored = BSON.encode({'_id': model.id, **model.model_dump(exclude={'id'})}).decode()

    assert stored['meta'] == meta
    assert stored['size'] == len(content)
    assert stored['sha256'] == file['sha256']
    for field in ('_id', 'source_id', 'file_set_id', 'content_id'):
        assert stored[field] == file[field]
    assert FileModel.model_validate(stored) == model
    assert 'Данные клиента' not in repr(model)


@pytest.mark.parametrize(
    ('field', 'value'),
    [('path', ''), ('source_id', 'bad-id'), ('content_id', None), ('size', -1), ('size', False), ('sha256', 'abc')],
)
def test_invalid_file_fields(file, field, value):
    with pytest.raises(ValidationError) as error:
        FileModel.model_validate({**file, field: value})
    assert error.value.errors()[0]['loc'] == (field,)


@pytest.mark.parametrize(
    'path,meta', [('demo.box.json', None), ('demo.sls', {}), ('manifest.yaml', {'fun': 'test.ping'})]
)
def test_only_template_descriptions_have_metadata(file, path, meta):
    with pytest.raises(ValidationError, match='Template metadata'):
        FileModel.model_validate({**file, 'path': path, 'meta': meta})


def test_revision_document_and_public_projection(source):
    raw = {
        '_id': ObjectId(),
        'source_id': source['_id'],
        'file_set_id': ObjectId(),
        'source_version': 0,
        'created': NOW,
        'modified': NOW,
        'checksum': 'c' * 64,
        'description': None,
        'published': False,
    }
    assert RevisionModel.model_validate(raw).model_dump() == {
        **{k: v for k, v in raw.items() if k != '_id'},
        'id': raw['_id'],
    }
    view = RevisionViewSchema.model_validate(raw).model_dump(mode='json', by_alias=True)
    assert view == {
        'id': str(raw['_id']),
        'description': None,
        'created': '2026-12-18T12:30:00.000000Z',
        'source_version': 0,
        'checksum': 'c' * 64,
        'published': False,
    }
    for invalid in ({'source_version': -1}, {'checksum': 'A' * 64}, {'published': None}):
        with pytest.raises(ValidationError):
            RevisionModel.model_validate({**raw, **invalid})
