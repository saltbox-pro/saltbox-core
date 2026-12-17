import pytest
from bson import ObjectId
from faststream import ContextRepo

from saltbox_core.event_bus.rabbit import app
from saltbox_core.scheduler.handlers.run_task import run_task_handler
from saltbox_sdk.scheduler.messages import RunTaskEventBusMessage


@pytest.mark.asyncio
async def test_scheduled_task_saves_pillars_without_saving_defaults(mocked_db, mocker):
    mocker.patch.object(app, 'get_mongo_db', return_value=mocked_db)
    mocker.patch.object(app, 'get_redis_now', return_value=mocker.Mock())
    mocker.patch.object(app, 'reset_mongo_client', new_callable=mocker.AsyncMock)
    context = mocker.Mock(spec=ContextRepo)
    services = {}
    context.set_global.side_effect = services.__setitem__
    context.get.side_effect = services.__getitem__
    sleep = {'action': 'fixed', 'delay': 3}
    collection_id = ObjectId()
    template_id = ObjectId()
    message = RunTaskEventBusMessage(
        sender='scheduler',
        task_id='schedule-1',
        process_id='process-1',
        fun='run_task',
        data={
            'collection_id': str(collection_id),
            'task_template_id': str(template_id),
            'data': {'kwargs': {'pillar': {'sleep': sleep}}},
            'save_pillars_as_default': False,
        },
    )

    async with app.lifespan(context):
        service = context.get('task_service')
        mocker.patch.object(service.collections_service, 'get', return_value=mocker.Mock(id=collection_id))
        template = mocker.Mock(id=template_id, defaults=None, fun='state.apply', secret_pillars=[])
        template.name = 'test.random_result'
        mocker.patch.object(service.task_template_service, 'get', return_value=template)
        mocker.patch.object(
            service.task_template_service, 'get_validated_data', side_effect=lambda template_id, data: data
        )
        mocker.patch.object(
            service,
            'get',
            side_effect=lambda query, session: mocker.Mock(
                id=query, task_template_id=template_id, target_collection_id=collection_id, target_query={}
            ),
        )
        mocker.patch.object(service.task_status_service, 'create')
        mocker.patch.object(service, 'fill_task_minions')
        mocker.patch.object(service, '_notify')
        mocker.patch.object(service, 'run')
        result = await run_task_handler(message, context)
        service.run.assert_awaited_once_with(query=ObjectId(result['task_id']))

    pillars = list(mocked_db.db.pillars.find())
    assert len(pillars) == 1
    assert pillars[0]['pillarenv'] == f'task:{result["task_id"]}'
    assert pillars[0]['name'] == 'sleep'
    assert pillars[0]['value'] == sleep


@pytest.mark.asyncio
@pytest.mark.parametrize('nested', [True, False])
async def test_scheduler_preserves_targeting(nested, mocker):
    service = mocker.AsyncMock()
    context = mocker.Mock()
    context.get.return_value = service
    targeting = {
        'collection_slug': 'abc',
        'query': {'grains.os': 'Ubuntu'},
        'minions': [{'minion_id': 'a', 'salt_master': 'm'}],
    }
    data = {'targeting': targeting} if nested else targeting.copy()
    message = RunTaskEventBusMessage(
        sender='scheduler', task_id='1', process_id='2', fun='run_task', data={**data, 'fun': 'test.ping'}
    )
    await run_task_handler(message, context)
    assert service.create.await_args.kwargs['data'].targeting.model_dump(exclude_none=True) == targeting


@pytest.mark.asyncio
async def test_scheduler_rejects_mixed_targets(mocker):
    context = mocker.Mock()
    context.get.return_value = mocker.AsyncMock()
    message = RunTaskEventBusMessage(
        sender='scheduler',
        task_id='1',
        process_id='2',
        fun='run_task',
        data={'targeting': {'collection_slug': 'root'}, 'query': {'grains.os': 'Ubuntu'}, 'fun': 'test.ping'},
    )
    with pytest.raises(ValueError, match='mix'):
        await run_task_handler(message, context)
    context.get.return_value.create.assert_not_called()
