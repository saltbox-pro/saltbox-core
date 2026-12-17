from datetime import UTC, datetime

from saltbox_core.tasks.schemas.policy.minion import MinionPolicyGroupSchema
from saltbox_sdk.db.mongo.schemas_base import PyObjectId


def test_minion_policy_response_includes_task_weight():
    task_id = PyObjectId()
    collection = {'_id': PyObjectId(), 'slug': 'root', 'title': 'Root'}
    now = datetime.now(UTC)
    group = MinionPolicyGroupSchema.model_validate(
        {
            'target_collection': collection,
            'policies': [
                {
                    '_id': PyObjectId(),
                    'created': now,
                    'modified': now,
                    'obj_id': task_id,
                    'task': {'_id': task_id, 'weight': 37, 'created': now},
                    'target_collection': collection,
                }
            ],
        }
    )

    assert group.model_dump(mode='json', by_alias=True)['policies'][0]['task']['weight'] == 37
