from datetime import timedelta
from itertools import permutations

import pytest
from pydantic import ValidationError

from saltbox_core.tasks.exceptions import PolicyTreeCycleError
from saltbox_core.tasks.policy_ordering import PolicyExecutionInfo, PolicyExecutionQueue, PolicyTree
from saltbox_core.tasks.repositories.policy.minion import PolicyMinionRepository
from saltbox_core.tasks.schemas.policy.minion import PolicyForMinionSchema
from saltbox_core.tasks.schemas.policy.policy import PolicyCreateRequestSchema, PolicySafeUpdateSchema
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.utilities.helpers import utc_now


def test_policy_tree_rejects_cycle():
    policy_id = PyObjectId()
    policy = PolicyForMinionSchema(_id=policy_id, parent_id=policy_id, created=utc_now())

    with pytest.raises(PolicyTreeCycleError) as error:
        PolicyTree([policy]).get_ordered_ids()

    assert error.value.status_code == 422
    assert error.value.detail == 'Cycle in policy tree'


def test_policy_order():
    ids = [PyObjectId() for _ in range(12)]
    now = utc_now()
    nodes = [
        PolicyForMinionSchema(_id=ids[i], parent_id=ids[p] if p else None, weight=w, created=now)
        for i, p, w in [
            (4, 0, 2),
            (8, 4, 1),
            (2, 3, 1),
            (6, 3, 2),
            (3, 0, 1),
            (9, 4, 2),
            (7, 3, 3),
            (11, 2, 1),
            (10, 2, 1),
        ]
    ]
    assert PolicyTree(nodes).get_ordered_ids() == [ids[i] for i in (3, 4, 2, 6, 7, 8, 9, 10, 11)]


@pytest.mark.parametrize(
    ('status', 'condition', 'expected'),
    [
        ('pending', 'any', 'blocked'),
        ('failed', 'any', 'pending'),
        ('failed', 'only_success', 'unreachable'),
        ('success', 'only_success', 'pending'),
        ('unreachable', 'any', 'blocked'),
    ],
)
def test_parent(status, condition, expected):
    parent, child = PyObjectId(), PyObjectId()
    entry = PolicyExecutionInfo(child, 'pending', parent, condition)
    assert (
        PolicyExecutionQueue([PolicyExecutionInfo(parent, status, None, None), entry]).resolve_status(child) == expected
    )
    assert PolicyExecutionQueue([entry]).resolve_status(child) == 'unreachable'


@pytest.mark.parametrize(
    'data',
    [
        {'parent_id': None},
        {'condition': None},
        {'requirements': []},
        {'query': {}},
        {'parent_id': PyObjectId(), 'condition': None},
        {'condition': 'only_failed', 'parent_id': PyObjectId()},
    ],
)
def test_invalid_patch(data):
    with pytest.raises(ValidationError):
        PolicySafeUpdateSchema.model_validate(data)


def test_policy_targets_whole_collection():
    for key, value in [('query', {}), ('minions', []), ('target_query', {})]:
        with pytest.raises(ValidationError):
            PolicyCreateRequestSchema(fun='test.ping', targeting={'collection_slug': 'root', key: value})


@pytest.mark.parametrize(
    ('result', 'condition', 'expected'),
    [
        ('success', 'only_success', 'blocked'),
        ('success', 'any', 'blocked'),
        ('failed', 'only_success', 'pending'),
        ('failed', 'any', 'blocked'),
    ],
)
def test_restarted_parent_before_child_recheck(result, condition, expected):
    root, child, later = PyObjectId(), PyObjectId(), PyObjectId()
    entries = [
        PolicyExecutionInfo(root, result, None, None),
        PolicyExecutionInfo(child, 'unreachable', root, condition),
        PolicyExecutionInfo(later, 'pending', None, None),
    ]
    assert PolicyExecutionQueue(entries).resolve_status(later) == expected
    assert PolicyExecutionQueue(entries[1:]).resolve_status(later) == 'pending'


def test_bfs_and_admission_for_all_input_permutations():
    ids = [PyObjectId() for _ in range(12)]
    now = utc_now()
    nodes = [
        PolicyForMinionSchema(_id=ids[i], parent_id=ids[p] if p else None, weight=w, created=now)
        for i, p, w in [(3, 0, 1), (2, 3, 100), (6, 3, 200), (7, 3, 300), (10, 2, 100), (11, 2, 200)]
    ]
    expected = [ids[i] for i in (3, 2, 6, 7, 10, 11)]
    for items in permutations(nodes):
        assert PolicyTree(items).get_ordered_ids() == expected

    entries = [
        PolicyExecutionInfo(node.id, 'pending', node.parent_id, 'only_success' if node.parent_id else None)
        for node in nodes
    ]
    for index, current in enumerate(expected):
        queue = PolicyExecutionQueue(entries)
        assert queue.resolve_status(current) == 'pending'
        for later in expected[index + 1 :]:
            assert queue.resolve_status(later) == 'blocked'
        entries[index] = entries[index]._replace(status='success')


def test_two_roots_four_levels_and_equal_weights():
    ids = [PyObjectId() for _ in range(15)]
    # 10 wins by creation time despite its larger id. 8 and 9 tie on both weight and time.
    ids[10], ids[11] = ids[11], ids[10]
    now = utc_now()
    nodes = [
        PolicyForMinionSchema(
            _id=ids[i],
            parent_id=ids[p] if p else None,
            weight=w,
            created=now - timedelta(seconds=1) if i == 10 else now,
        )
        for i, p, w in [
            (14, 10, 1),
            (13, 8, 1),
            (12, 6, 1),
            (11, 2, 100),
            (10, 2, 100),
            (9, 4, 1),
            (8, 4, 1),
            (7, 3, 300),
            (6, 3, 200),
            (2, 3, 100),
            (4, 0, 200),
            (3, 0, 100),
        ]
    ]
    assert PolicyTree(nodes).get_ordered_ids() == [ids[i] for i in (3, 4, 2, 6, 7, 8, 9, 10, 11, 12, 13, 14)]


def test_unreachable_becomes_root_after_edit():
    first, later = PyObjectId(), PyObjectId()
    queue = PolicyExecutionQueue(
        [
            PolicyExecutionInfo(first, 'unreachable', None, None),
            PolicyExecutionInfo(later, 'pending', None, None),
        ]
    )
    assert queue.resolve_status(later) == 'blocked'
    assert queue.resolve_status(first) == 'pending'
    assert queue.resolve_status(PyObjectId()) is None


def test_unreachable_branch_does_not_block_independent_policy():
    root, parent, child, later = [PyObjectId() for _ in range(4)]
    queue = PolicyExecutionQueue(
        [
            PolicyExecutionInfo(root, 'failed', None, None),
            PolicyExecutionInfo(parent, 'unreachable', root, 'only_success'),
            PolicyExecutionInfo(child, 'unreachable', parent, 'any'),
            PolicyExecutionInfo(later, 'pending', None, None),
        ]
    )
    assert queue.resolve_status(child) == 'unreachable'
    assert queue.resolve_status(later) == 'pending'


def test_policy_minion_queue_lookup_has_its_own_index():
    indexes = PolicyMinionRepository.Meta.collection_index_to_keys
    assert [('minion_inner_id', 1)] in indexes.values()
    assert indexes['obj_id_minion_inner_id_unique'] == [('obj_id', 1), ('minion_inner_id', 1)]
