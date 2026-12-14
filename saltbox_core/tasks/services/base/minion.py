from collections.abc import AsyncIterator, Callable
from typing import Any, ClassVar, Literal

from pydantic import BaseModel
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis import exceptions as redis_exceptions
from redis.asyncio import Redis

from saltbox_core.config import logger
from saltbox_core.jobs.schemas.job_return_schemas import JobReturnStatus
from saltbox_core.tasks.repositories.base.base_task import BaseTaskRepository
from saltbox_core.tasks.repositories.base.minion import BaseMinionRepository
from saltbox_core.tasks.schemas.base.base_task import TaskForStatusUpdateSchema
from saltbox_core.tasks.schemas.base.minion import (
    BaseMinionCreateSchema,
    BaseMinionExportSchema,
    BaseMinionModel,
    BaseMinionStatusCode,
    BaseMinionUpdateSchema,
    TaskMinionForTaskStatusUpdateSchema,
)
from saltbox_sdk.db.mongo.schemas_base import PyObjectId, SortOrder
from saltbox_sdk.exceptions import ObjectNotFoundException
from saltbox_sdk.serivces.mongo_base_with_notify_service import MongoBaseWithNotifyService
from saltbox_sdk.utilities.helpers import utc_now


class BaseMinionService[
    RepositoryT: BaseMinionRepository,
    ModelT: BaseMinionModel,
    CreateSchemaT: BaseMinionCreateSchema,
    UpdateSchemaT: BaseMinionUpdateSchema,
](MongoBaseWithNotifyService[RepositoryT, ModelT, CreateSchemaT, UpdateSchemaT]):
    object_channel: ClassVar[str]
    export_schema: ClassVar[type[BaseMinionExportSchema]]

    def __init__(self, repo: RepositoryT, rdb: Redis, object_repository: BaseTaskRepository):
        super().__init__(repo=repo, rdb=rdb)
        self.object_repository = object_repository

    @property
    def status_code_type(self) -> type[BaseMinionStatusCode]:
        return self.repo.status_code_type

    @property
    def notify_taskiq_task(self) -> Callable:
        from saltbox_core.db.tiq_tasks import send_notify_by_mongo_service

        return send_notify_by_mongo_service

    @property
    def service_name(self) -> str:
        return f'{self.object_channel}_minion_service'

    def _get_notify_channel(self, obj: BaseModel, action: str) -> str | None:
        if isinstance(obj, BaseMinionModel) and action in ('create', 'update', 'delete'):
            return f'{self.object_channel}-minion:{obj.obj_id}:{obj.id}:{action}'
        return None

    async def run_notify(self, obj_id: PyObjectId, action: str) -> None:
        try:
            obj = await self.get(query=obj_id)
            channel = self._get_notify_channel(obj, action)
            if channel:
                parent = await self.object_repository.get(query=obj.obj_id)
                async with self.rdb.pipeline() as pipe:
                    pipe.publish(channel=channel, message=self._prepare_pub_message(obj=obj))
                    pipe.publish(
                        channel=f'{self.object_channel}:{obj.obj_id}:update',
                        message=self._prepare_pub_message(obj=parent),
                    )
                    await pipe.execute()
        except redis_exceptions.RedisError as e:
            logger.error(e)
        except ObjectNotFoundException:
            logger.debug(f'Object "{self.repo.Meta.collection_name}" for notifying not found by query: {obj_id}')

    async def delete_by_minion_ids(
        self, minion_ids: list[PyObjectId], *, session: MongoAsyncClientSession | None = None
    ) -> int:
        return await self.repo.delete_many({'minion_inner_id': {'$in': minion_ids}}, session=session)

    async def apply_job_result(
        self,
        obj_id: PyObjectId,
        salt_master: str,
        minion_id: str,
        result: Literal[JobReturnStatus.success, JobReturnStatus.failed, JobReturnStatus.timeout],
    ) -> None:
        codes = self.status_code_type
        query: dict[str, Any] = {'obj_id': obj_id, 'master': salt_master, 'minion_id': minion_id}
        if result == JobReturnStatus.timeout:
            query['status'] = {'$ne': codes.pending}
        minion = await self.get(query=query, projection_model=TaskMinionForTaskStatusUpdateSchema)

        data: dict[str, Any]
        if result == JobReturnStatus.success:
            data = {'status': codes.success, 'finished_dt': utc_now()}
        else:
            owner = await self.object_repository.get(query=obj_id, projection_model=TaskForStatusUpdateSchema)
            if minion.count_runs >= owner.max_retries:
                data = {'status': codes.failed, 'finished_dt': utc_now()}
            else:
                data = {'status': codes.pending}

        await self.update(query=minion.id, data=data)
        if result == JobReturnStatus.timeout:
            await self.object_repository.update(query=obj_id, data={})

    async def fail_job_launch(self, obj_id: PyObjectId, salt_master: str, minion_ids: list[str]) -> None:
        await self.bulk_update(
            query={'obj_id': obj_id, 'master': salt_master, 'minion_id': {'$in': minion_ids}},
            data={'status': self.status_code_type.failed},
        )

    async def iter_export_rows(
        self,
        query: dict[str, Any] | None,
        sort: dict[str, SortOrder] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        async for minion in self.iter_list(query, sort=sort, projection_model=self.export_schema):
            yield minion.model_dump()
