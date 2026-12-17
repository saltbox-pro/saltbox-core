from collections import defaultdict
from collections.abc import Iterable
from typing import NamedTuple

from saltbox_core.tasks.schemas.policy.minion import PolicyForMinionSchema, PolicyMinionStatusCode
from saltbox_core.tasks.schemas.policy.policy import PolicyCondition, PolicyForCollectionSchema
from saltbox_core.tasks.schemas.policy.status import PolicyStatusCode
from saltbox_sdk.db.mongo.schemas_base import PyObjectId
from saltbox_sdk.exceptions import SaltBoxValidationException
from saltbox_sdk.utilities.tree import iter_bfs


class PolicyTreeCycleError(SaltBoxValidationException):
    detail = 'Cycle in policy tree'


class PolicyTree:
    def __init__(self, items: Iterable[PolicyForMinionSchema | PolicyForCollectionSchema]) -> None:
        by_id = {item.id: item for item in items}
        self._size = len(by_id)
        self._children: dict[PyObjectId | None, list[PyObjectId]] = defaultdict(list)
        for item in sorted(by_id.values(), key=lambda policy: (policy.weight, policy.created, policy.id)):
            # A missing parent affects execution, but must not hide the child from the minion view.
            parent_id = item.parent_id if item.parent_id in by_id else None
            self._children[parent_id].append(item.id)

    def get_ordered_ids(self) -> list[PyObjectId]:
        ordered = list(iter_bfs(self._children[None], self._children.__getitem__))
        if len(ordered) != self._size:
            raise PolicyTreeCycleError
        return ordered


class PolicyExecutionInfo(NamedTuple):
    task_id: PyObjectId
    status: PolicyMinionStatusCode
    parent_id: PyObjectId | None
    condition: PolicyCondition | None

    def is_active_predecessor(self, task_status: PolicyStatusCode | None) -> bool:
        if task_status == PolicyStatusCode.stopping:
            return self.status == PolicyMinionStatusCode.in_work
        return task_status in PolicyStatusCode.get_active_codes()


class PolicyExecutionQueue:
    """Ordered active policies for one minion."""

    def __init__(self, policies: Iterable[PolicyExecutionInfo]) -> None:
        self._policies = {policy.task_id: policy for policy in policies}

    def _is_dependency_satisfied(self, policy: PolicyExecutionInfo) -> bool:
        if policy.parent_id is None:
            return True
        parent = self._policies.get(policy.parent_id)
        if parent is None:
            return False
        return parent.status == PolicyMinionStatusCode.success or (
            parent.status == PolicyMinionStatusCode.failed and policy.condition == PolicyCondition.any
        )

    def _is_resolved(self, policy: PolicyExecutionInfo) -> bool:
        if policy.status == PolicyMinionStatusCode.unreachable:
            # The parent may have restarted before the watcher revisited this child.
            return not self._is_dependency_satisfied(policy)
        return policy.status in (PolicyMinionStatusCode.success, PolicyMinionStatusCode.failed)

    def resolve_status(self, task_id: PyObjectId) -> PolicyMinionStatusCode | None:
        current = self._policies.get(task_id)
        if current is None:
            return None

        for predecessor in self._policies.values():
            if predecessor.task_id == task_id:
                break
            if not self._is_resolved(predecessor):
                return PolicyMinionStatusCode.blocked

        if not self._is_dependency_satisfied(current):
            return PolicyMinionStatusCode.unreachable
        return PolicyMinionStatusCode.pending
