from saltbox_core.tasks.schemas.base.status import TaskStopReason
from saltbox_core.tasks.schemas.task.task import TaskForLifespanModel
from saltbox_core.tasks.services.base.lifespan import BaseTaskLifespanService
from saltbox_core.tasks.services.task.minion import TaskMinionService
from saltbox_core.tasks.services.task.task import TaskService


class TaskLifespanService(BaseTaskLifespanService[TaskService, TaskMinionService, TaskForLifespanModel]):
    async def _process_active(self, obj: TaskForLifespanModel) -> None:
        codes = self.minion_service.status_code_type
        if await self._dispatch_jobs(obj, (codes.pending, codes.busy, codes.in_work)):
            await self.service.update(
                query=obj.id,
                expected_status=obj.status.type,
                data={
                    'status': self.service.status_code_type.finished,
                    'status_data': {'reason': TaskStopReason.completed},
                },
            )
