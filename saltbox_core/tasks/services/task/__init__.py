from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from saltbox_core.tasks.services.task.task import TaskService, get_task_service

__all__ = ['TaskService', 'get_task_service']


def __getattr__(name: str) -> object:
    # Resolve the service lazily because importing it also initializes the broker.
    if name in __all__:
        from saltbox_core.tasks.services.task import task

        return getattr(task, name)
    raise AttributeError(name)
