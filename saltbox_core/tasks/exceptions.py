from fastapi import status

from saltbox_core.exceptions import CoreException


class TasksException(CoreException):
    """Base exception for tasks and policies."""

    detail: str = 'An error occurred in the tasks service.'


class PolicyTreeLockException(TasksException):
    """Raised when the policy tree lock fails."""

    status_code: int = status.HTTP_503_SERVICE_UNAVAILABLE
    detail: str = 'Cannot lock the policy tree. Retry the change.'


class IncompatiblePolicyDependenciesException(TasksException):
    """Raised when starting a policy with unresolved dependencies."""

    status_code: int = status.HTTP_409_CONFLICT
    detail: str = (
        'Incompatible policy dependencies. Review status.data.requirements '
        'and save parent_id and condition before starting.'
    )


class PolicyTreeCycleError(TasksException):
    """Raised when policy dependencies form a cycle."""

    status_code: int = status.HTTP_422_UNPROCESSABLE_ENTITY
    detail: str = 'Cycle in policy tree'
