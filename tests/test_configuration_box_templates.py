import json

import pytest
from pydantic import TypeAdapter, ValidationError

from saltbox_core.config import SETTINGS
from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxValidationException
from saltbox_core.configuration_boxes.repositories.file import FileRepository
from saltbox_core.configuration_boxes.schemas.file import WorkingCopyPath
from saltbox_core.configuration_boxes.schemas.template import (
    TemplateCreateRequestSchema,
    TemplateMetaSchema,
    TemplateUpdateRequestSchema,
)
from saltbox_core.configuration_boxes.services.file import FileService
from saltbox_core.configuration_boxes.utils import TemplatePath


@pytest.fixture
def file_service(mocked_db):
    return FileService(FileRepository(mocked_db))


@pytest.mark.parametrize('path', ['', '/absolute', 'a/', 'a//b', './b', 'a/../b', 'a\\b', 'a\x00b'])
def test_invalid_paths(path):
    with pytest.raises(ValidationError):
        TypeAdapter(WorkingCopyPath).validate_python(path)


@pytest.mark.parametrize('directory', [None, 'one/two.v1'])
def test_template_paths_round_trip(directory):
    prefix = f'{directory}/' if directory else ''
    path = TemplatePath.from_name('demo', directory)
    assert path.name == 'demo'
    assert path.description == f'{prefix}demo.box.json'
    assert path.sls == f'{prefix}demo.sls'
    assert TemplatePath.from_description(path.description) == TemplatePath.from_sls(path.sls) == path


@pytest.mark.parametrize(
    ('sls', 'state_name'),
    [
        ('ping.sls', 'ping'),
        ('demo/message.sls', 'demo.message'),
        ('demo/message/init.sls', 'demo.message'),
        ('demo/message/init/init.sls', 'demo.message.init'),
        ('init.sls', 'init'),
        ('init/example.sls', 'init.example'),
    ],
)
def test_sls_state_name(sls, state_name):
    assert TemplatePath.from_sls(sls).state_name == state_name


@pytest.mark.parametrize('fun', ['grains.items', 'STATE.APPLY'])
def test_editor_bodies_preserve_input(file_service, fun):
    meta = {
        'fun': fun,
        'json_schema': {},
        'defaults': {'batch_size': 0, 'ttl': None},
        'extra': {'text': 'данные'},
        'ui_schema': {'anything': ['x', False]},
        'query': {'a': {'$in': [1]}},
    }
    create = TemplateCreateRequestSchema.model_validate({'file_name': 'demo', 'meta': meta})
    update = TemplateUpdateRequestSchema.model_validate({'sls_raw': '', 'meta': meta})
    for request in (create, update):
        saved, data = file_service.prepare_template(request)
        assert meta == saved == json.loads(data)


def test_template_rejects_nonfinite_json_values(file_service):
    meta = TemplateMetaSchema(fun='test.ping', json_schema={}, extra=float('nan'))
    request = TemplateCreateRequestSchema(file_name='demo', meta=meta)
    with pytest.raises(ConfigurationBoxValidationException, match='meta: invalid JSON value'):
        file_service.prepare_template(request)


@pytest.mark.parametrize('name', ['x/y', '..', 'x.sls', '  ', 'a\\b'])
def test_file_name_is_one_component_without_extension(name):
    with pytest.raises(ConfigurationBoxValidationException):
        TemplatePath.from_name(name)


@pytest.mark.parametrize(
    'invalid',
    [
        {'fun': 'x'},
        {'fun': 'bad name.test'},
        {'fun': '.ping'},
        {'fun': 'test.'},
        {'fun': 'a.b.c'},
        {'fun': 'test.функция'},
        {'fun': 'test.ping '},
        {'json_schema': []},
        {'json_schema': {'properties': {'text': {'pattern': 'x{99999999999}'}}}},
        {'ui_schema': []},
        {'defaults': {'ttl': SETTINGS.jobs_max_ttl + 1}},
        {'defaults': {'max_jobs_count_at_same_time': 0}},
        {'defaults': {'batch_size': True}},
        {'defaults': {'retry_delay': -1}},
        {'query': {'$unsupported': {}}},
        {'file_name': 'x'},
        {'directory': 'x'},
        {'sls_raw': ''},
    ],
)
def test_invalid_meta(invalid):
    with pytest.raises(ValidationError):
        TemplateMetaSchema.model_validate({'fun': 'test.ping', 'json_schema': {}, **invalid})


def test_invalid_schema_identifies_bad_property():
    with pytest.raises(ValidationError, match=r'properties\.mode\.type'):
        TemplateMetaSchema(fun='test.ping', json_schema={'properties': {'mode': {'type': 'bad'}}})


@pytest.mark.parametrize('sls', ['', None, '  \n'])
def test_state_apply_needs_nonempty_sls(file_service, sls):
    meta = TemplateMetaSchema(fun='state.apply', json_schema={})
    request = TemplateCreateRequestSchema(file_name='demo', meta=meta, sls_raw=sls)
    with pytest.raises(ConfigurationBoxValidationException, match='sls_raw'):
        file_service.prepare_template(request)


@pytest.mark.parametrize('fun', ['test.ping', 'STATE.APPLY'])
def test_function_rejects_nonempty_sls(file_service, fun):
    meta = TemplateMetaSchema(fun=fun, json_schema={})
    request = TemplateUpdateRequestSchema(meta=meta, sls_raw='content')
    with pytest.raises(ConfigurationBoxValidationException, match='sls_raw'):
        file_service.prepare_template(request)
