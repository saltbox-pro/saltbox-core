from unittest.mock import AsyncMock

import pytest
from pymongo.errors import OperationFailure
from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError

from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxStorageException
from saltbox_core.configuration_boxes.schemas.source import SourceCreateRequestSchema
from saltbox_core.configuration_boxes.services.working_copy import WorkingCopyService
from saltbox_core.configuration_boxes.utils import serialize_manifest


def test_manifest_keeps_other_keys_and_clears_description():
    yaml = YAML(typ='safe')
    assert yaml.load(serialize_manifest('Title', None)) == {'title': 'Title', 'description': None}
    previous = b'title: old\ndescription: old\ncustom:\n  name: other\n'
    assert yaml.load(serialize_manifest('New', None, previous)) == {
        'title': 'New',
        'description': None,
        'custom': {'name': 'other'},
    }


def test_manifest_serialization_error_hides_yaml_details(mocker):
    mocker.patch.object(YAML, 'dump', side_effect=YAMLError('private data'))
    with pytest.raises(ConfigurationBoxStorageException) as error:
        serialize_manifest('Title', None)
    assert error.value.detail == 'manifest.yaml: cannot serialize YAML'


@pytest.mark.asyncio
@pytest.mark.parametrize('unknown', [True, False])
async def test_commit_failure_never_replays_the_request(mocker, unknown):
    labels = ['UnknownTransactionCommitResult'] if unknown else []
    failure = OperationFailure('internal message', 2, details={'errorLabels': labels})
    attempt = mocker.patch('saltbox_core.configuration_boxes.services.working_copy.transact', side_effect=failure)
    service = WorkingCopyService(mocker.Mock(), mocker.Mock(), AsyncMock())
    with pytest.raises(OperationFailure) as error:
        await service.create_source(SourceCreateRequestSchema(title='Example'))
    assert error.value is failure
    attempt.assert_awaited_once()
    service.store.write_bytes.assert_awaited_once()
