import json
from datetime import UTC, datetime

import pytest

from saltbox_core.salt.handlers.job_return_handler import JobReturnMessageHandler
from saltbox_core.salt.handlers.new_job_handler import JobNewMessageHandler
from saltbox_sdk.db.schemas_base import Source


@pytest.mark.asyncio
@pytest.mark.parametrize('event', ['new_job', 'job_return'])
@pytest.mark.parametrize(
    ('source_type', 'id_field'), [('task', 'tid'), ('policy', 'pid'), ('task_system', None), ('policy_system', None)]
)
async def test_execution_metric_routing(mocker, event, source_type, id_field):
    redis = mocker.AsyncMock()
    services = {
        'redis_client': redis,
        'minion_service': mocker.Mock(),
        'job_service': mocker.Mock(),
        'job_return_service': mocker.Mock(),
    }
    jid = '20261214101010000000'
    if event == 'new_job':
        handler = JobNewMessageHandler(**services)
        tag = f'salt/job/{jid}/new'
        data = {'tgt': ['minion'], 'fun': 'state.apply'}
    else:
        handler = JobReturnMessageHandler(**services, broker=mocker.Mock())
        tag = f'salt/job/{jid}/ret/minion'
        data = {'return': False, 'success': False}
    data['stamp'] = datetime.now(UTC)

    await handler.process_metrics(
        handler.tag_patterns[0].fullmatch(tag), 'master', tag, data, source=Source(type=source_type, id='same-id')
    )

    publications = [
        (call.kwargs['channel'], json.loads(call.kwargs['message'])) for call in redis.publish.await_args_list
    ]
    general_channel, general = publications[0]
    assert general_channel == f'metrics:{event}'
    assert general['jid'] == jid
    assert not {'tid', 'pid', 'job_status'}.intersection(general)
    if id_field is None:
        assert len(publications) == 1
    else:
        extra = {id_field: 'same-id'}
        if event == 'job_return':
            extra['job_status'] = 'failed'
        assert publications[1:] == [(f'metrics:{source_type}:{event}', {**general, **extra})]
