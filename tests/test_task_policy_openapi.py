import pytest
from fastapi import FastAPI

from saltbox_core.tasks.routers.policy import router as policy_router
from saltbox_core.tasks.routers.task import router as task_router


@pytest.fixture(scope='module')
def openapi():
    app = FastAPI()
    app.include_router(task_router)
    app.include_router(policy_router)
    return app.openapi()


@pytest.mark.parametrize(('prefix', 'path_id', 'is_policy'), [('/tasks', '{tid}', False), ('/policies', '{pid}', True)])
def test_entity_contracts(openapi, prefix, path_id, is_policy):
    paths = openapi['paths']

    def resolve(ref):
        return openapi['components']['schemas'][ref['$ref'].rsplit('/', 1)[1]]

    entity = 'policy' if is_policy else 'task'
    bulk_stop = paths[f'{prefix}/bulk_stop']['post']
    body = resolve(bulk_stop['requestBody']['content']['application/json']['schema'])
    ids_field = f'{entity}_ids'
    assert set(body['properties']) == {ids_field}
    assert body['required'] == [ids_field]
    assert body['properties'][ids_field]['minItems'] == 1
    response = bulk_stop['responses']['200']['content']['application/json']['schema']
    item = resolve(response['items'])
    assert set(item['properties']) == set(item['required']) == {f'{entity}_id', 'status'}
    status_codes = resolve(item['properties']['status'])['enum']
    assert ('wait_minions' in status_codes) == is_policy

    returns = paths[f'{prefix}/{path_id}/jobs/returns']['get']
    assert {p['name']: p['required'] for p in returns['parameters'] if p['in'] == 'query'} == {
        f'{entity}_minion_mongo_id': True,
    }

    for operation in (paths[prefix]['post'], paths[f'{prefix}/{path_id}']['patch']):
        schema = resolve(operation['requestBody']['content']['application/json']['schema'])
        assert 'task_type' not in schema['properties']
        for field in ('requirements', 'weight'):
            assert (field in schema['properties']) == is_policy

    for suffix, field, codes in [
        ('statuses', 'type', ['wait_minions']),
        ('minions', 'status', ['blocked', 'unreachable']),
    ]:
        operation = paths[f'{prefix}/{path_id}/{suffix}']['post']
        page = resolve(operation['responses']['200']['content']['application/json']['schema'])
        item = resolve(page['properties']['data']['items'])
        enum = resolve(item['properties'][field])['enum']
        for code in codes:
            assert (code in enum) == is_policy


@pytest.mark.parametrize(
    ('resource', 'identifier', 'singular', 'restart_id'),
    [('tasks', '{tid}', 'task', 'restart_failed'), ('policies', '{pid}', 'policy', 'policy_restart_failed')],
)
def test_gateway_operations(openapi, resource, identifier, singular, restart_id):
    operations = {
        ('post', ''): ('create', f'{singular}_create'),
        ('post', '/list'): ('list', f'{resource}_list'),
        ('get', '/filter-schema'): ('list', f'{resource}_filter_schema'),
        ('post', '/targeting/masters'): ('targeting', f'{singular}_targeting_masters'),
        ('get', f'/{identifier}'): ('read', f'{singular}_retrieve'),
        ('patch', f'/{identifier}'): ('update', f'{singular}_update'),
        ('post', f'/{identifier}/statuses'): ('read', f'{resource}_statuses'),
        ('post', f'/{identifier}/minions'): ('read', f'{resource}_minions'),
        ('post', f'/{identifier}/minions/export'): ('read', f'{resource}_minions_export'),
        ('post', f'/{identifier}/jobs'): ('read', f'{singular}_jobs'),
        ('get', f'/{identifier}/jobs/returns'): ('read', f'{singular}_jobs_returns'),
        ('post', f'/{identifier}/run'): ('run', f'{singular}_run'),
        ('post', f'/{identifier}/stop'): ('run', f'{singular}_stop'),
        ('post', '/bulk_stop'): ('run', f'{resource}_bulk_stop'),
        ('post', f'/{identifier}/restart_failed'): ('run', restart_id),
    }
    for (method, path), (rule, operation_id) in operations.items():
        operation = openapi['paths'][f'/{resource}{path}'][method]
        assert operation['operationId'] == operation_id
        assert operation['x-opa-policy'] == f'core.{resource}.{rule}'


def test_core_registers_task_and_policy_routes(openapi):
    from saltbox_core.main import app

    def gateway_operations(schema):
        return {
            (path, method): (op['operationId'], {key: value for key, value in op.items() if key.startswith('x-')})
            for path, methods in schema['paths'].items()
            if path.split('/')[1] in {'tasks', 'policies'}
            for method, op in methods.items()
        }

    assert gateway_operations(app.openapi()) == gateway_operations(openapi)
