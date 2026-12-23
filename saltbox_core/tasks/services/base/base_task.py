from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, ClassVar

from jsonschema.exceptions import ValidationError as JsonSchemaValidationError
from pydantic import BaseModel
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.asyncio import Redis

from saltbox_core.config import SETTINGS, logger
from saltbox_core.jobs.schemas.job_schemas import JobStatus
from saltbox_core.jobs.services.job_services import JobService
from saltbox_core.minion_collections.schemas.collection import CollectionModel
from saltbox_core.minion_collections.services.collection import CollectionService
from saltbox_core.minion_collections.services.minion import MinionService
from saltbox_core.pillars.schemas import PillarTgtType
from saltbox_core.pillars.services.pillar import PillarService
from saltbox_core.task_templates.schemas.template import TaskTemplateModel
from saltbox_core.task_templates.services.template import TaskTemplateService
from saltbox_core.tasks.repositories.base.base_task import BaseTaskRepository
from saltbox_core.tasks.schemas.base.base_task import (
    BaseTargetingMastersRequestSchema,
    BaseTargetingSchema,
    BaseTaskCreateInputSchema,
    BaseTaskCreateSchema,
    BaseTaskModel,
    BaseTaskStatusOnlySchema,
    BaseTaskUpdateSchema,
    RestartFailedBody,
    TaskTargetingMasterSchema,
)
from saltbox_core.tasks.schemas.base.minion import BaseMinionCreateSchema, TaskMinionInnerIdOnly
from saltbox_core.tasks.schemas.base.status import (
    BaseTaskStatusCode,
    BaseTaskStatusCreateSchema,
    TaskRunReason,
    TaskStopReason,
)
from saltbox_core.tasks.services.base.minion import BaseMinionService
from saltbox_core.tasks.services.base.status import BaseTaskStatusService
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.repository_base import MongoUpdateOperator
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId
from saltbox_sdk.db.mongo.transaction import transact
from saltbox_sdk.exceptions import ObjectNotFoundException, SaltBoxValidationException
from saltbox_sdk.serivces.mongo_base_with_notify_service import MongoBaseWithNotifyService


class BaseTaskService[
    RepositoryT: BaseTaskRepository,
    ModelT: BaseTaskModel,
    InputT: BaseTaskCreateInputSchema,
    TargetingT: BaseTargetingSchema,
    UpdateT: BaseTaskUpdateSchema,
    ShortT: BaseTaskStatusOnlySchema,
](MongoBaseWithNotifyService[RepositoryT, ModelT, InputT, UpdateT]):
    transactional_fields: ClassVar[frozenset[str]] = frozenset()
    object_channel: ClassVar[str]
    input_schema: type[InputT]
    create_schema: ClassVar[type[BaseTaskCreateSchema]]
    short_schema: type[ShortT]
    minion_create_schema: ClassVar[type[BaseMinionCreateSchema]]
    status_create_schema: ClassVar[type[BaseTaskStatusCreateSchema]]

    @property
    def status_code_type(self) -> type[BaseTaskStatusCode]:
        return self.repo.status_code_type

    @property
    def pillar_tgt_type(self) -> PillarTgtType:
        return self.repo.Meta.pillar_tgt_type

    def __init__(
        self,
        repo: RepositoryT,
        rdb: Redis,
        task_status_service: BaseTaskStatusService,
        task_template_service: TaskTemplateService,
        task_minion_service: BaseMinionService,
        collections_service: CollectionService,
        minion_service: MinionService,
        job_service: JobService,
        pillar_service: PillarService | None = None,
    ):
        super().__init__(repo=repo, rdb=rdb)

        self.task_status_service = task_status_service
        self.task_template_service = task_template_service
        self.task_minion_service = task_minion_service
        self.collections_service = collections_service
        self.minion_service = minion_service
        self.job_service = job_service
        self.pillar_service = pillar_service
        self.rdb = rdb

    @property
    def notify_taskiq_task(self) -> Callable:
        from saltbox_core.db.tiq_tasks import send_notify_by_mongo_service

        return send_notify_by_mongo_service

    @property
    def service_name(self) -> str:
        return f'{self.object_channel}_service'

    def _get_notify_channel(self, obj: BaseModel, action: str) -> str | None:
        if not hasattr(obj, 'id'):
            return None

        return {
            'create': f'{self.object_channel}:{obj.id}:create',
            'update': f'{self.object_channel}:{obj.id}:update',
            'delete': f'{self.object_channel}:{obj.id}:delete',
        }.get(action)

    async def __parse_salt_fun_params(
        self, data: InputT, task_template: TaskTemplateModel | None, *, session: MongoAsyncClientSession
    ) -> tuple[str, list | None, dict | None]:
        task_data: dict = {}
        if data.data and data.data.args:
            task_data['args'] = data.data.args
        if data.data and data.data.kwargs:
            task_data['kwargs'] = data.data.kwargs

        if task_template:
            fun = task_template.fun

            try:
                validated_data = await self.task_template_service.get_validated_data(
                    template_id=task_template.id, data=task_data, session=session
                )
            except JsonSchemaValidationError as err:
                raise SaltBoxValidationException(str(err)) from err

        elif data.fun:
            fun = data.fun
            validated_data = task_data
        else:
            msg = 'Either task_template_id or fun must be provided'
            raise SaltBoxValidationException(msg)

        task_arg = validated_data.get('args')
        task_kwarg = validated_data.get('kwargs')

        if task_template and task_template.fun == 'state.apply':
            task_kwarg = {} if not task_kwarg else task_kwarg

            if 'mods' not in task_kwarg:
                task_kwarg['mods'] = task_template.name

        return fun, task_arg, task_kwarg

    async def __get_target_collection(
        self, data: BaseTargetingSchema, *, session: MongoAsyncClientSession | None = None
    ) -> CollectionModel:
        try:
            if data.collection_slug:
                return await self.collections_service.get_by_slug(slug=data.collection_slug, session=session)
            if data.collection_id:
                return await self.collections_service.get(query=data.collection_id, session=session)
        except ObjectNotFoundException as e:
            msg = 'Collection not found'
            raise SaltBoxValidationException(msg) from e

        msg = 'Collection must be provided'
        raise SaltBoxValidationException(msg)

    async def __parse_input_create_schema(
        self, data: InputT, *, session: MongoAsyncClientSession
    ) -> tuple[BaseTaskCreateSchema, dict[str, Any]]:
        collection = await self.__get_target_collection(data.targeting, session=session)

        task_template: TaskTemplateModel | None = None

        task_defaults = {
            'batch_size': SETTINGS.tasks_defaults_batch_size,
            'max_jobs_count_at_same_time': SETTINGS.tasks_defaults_max_jobs_count_at_same_time,
            'max_retries': SETTINGS.tasks_defaults_max_retries,
            'retry_delay': SETTINGS.tasks_defaults_retry_delay,
        }

        if data.task_template_id:
            task_template = await self.task_template_service.get(query=data.task_template_id, session=session)

            if task_template.defaults:
                task_defaults.update(task_template.defaults.model_dump())

        fun, task_arg, task_kwarg = await self.__parse_salt_fun_params(
            data=data, task_template=task_template, session=session
        )

        if task_kwarg:
            pillars = task_kwarg.pop('pillar', {})
        else:
            pillars = {}

        return self.create_schema.model_validate(
            {
                **data.model_dump(
                    include=self.create_schema.model_fields.keys() - BaseTaskCreateSchema.model_fields.keys()
                ),
                'description': data.description,
                'task_template_id': data.task_template_id,
                'fun': fun,
                'arg': task_arg,
                'kwarg': task_kwarg,
                'target_collection_id': collection.id,
                **self._get_targeting_fields(data.targeting),
                'batch_size': data.batch_size if data.batch_size is not None else task_defaults['batch_size'],
                'max_retries': data.max_retries if data.max_retries is not None else task_defaults['max_retries'],
                'retry_delay': data.retry_delay if data.retry_delay is not None else task_defaults['retry_delay'],
                'ttl_jobs': data.ttl_jobs,
                'ttl_task': data.ttl_task,
                'max_jobs_count_at_same_time': (
                    data.max_jobs_count_at_same_time
                    if data.max_jobs_count_at_same_time is not None
                    else task_defaults['max_jobs_count_at_same_time']
                ),
                'user': data.user,
                'source': data.source,
            }
        ), pillars

    async def _validate_create(self, data: InputT, collection_id: PyObjectId, session: MongoAsyncClientSession) -> None:
        pass

    def _validate_run(self, task: ShortT) -> None:
        pass

    def _status_after_edit(self, task: ShortT, fields: set[str]) -> BaseTaskStatusCreateSchema | None:
        return None

    async def _validate_update(
        self, tasks: list[ShortT], data: dict[str, Any], session: MongoAsyncClientSession | None
    ) -> None:
        pass

    def _get_targeting_fields(self, targeting: TargetingT) -> dict[str, Any]:
        return {}

    def _build_targeting_queries(
        self,
        target_collection: CollectionModel,
        targeting: TargetingT | None = None,
    ) -> list[dict[str, Any]]:
        return [target_collection.full_query] if target_collection.full_query else []

    async def get_targeting_masters(
        self, data: BaseTargetingMastersRequestSchema[TargetingT]
    ) -> list[TaskTargetingMasterSchema]:
        if data.task_template_id:
            try:
                await self.task_template_service.get(query=data.task_template_id, projection_model=EmptyModel)
            except ObjectNotFoundException as e:
                msg = 'Task template not found'
                raise SaltBoxValidationException(msg) from e

        collection = await self.__get_target_collection(data.targeting)
        queries = self._build_targeting_queries(target_collection=collection, targeting=data.targeting)

        masters = await self.minion_service.get_targeting_masters(
            query={'$and': queries} if queries else {}, sort=data.sort
        )

        return [TaskTargetingMasterSchema.model_validate(master) for master in masters]

    async def __get_minions_by_targeting(
        self,
        task_id: PyObjectId,
        target_collection: CollectionModel,
        targeting: TargetingT | None = None,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> list[PyObjectId]:
        queries = self._build_targeting_queries(target_collection=target_collection, targeting=targeting)

        minions_in_task = await self.task_minion_service.get_list(
            query={'obj_id': task_id},
            session=session,
            projection_model=TaskMinionInnerIdOnly,
        )
        if minions_in_task:
            queries.append({'_id': {'$nin': [minion.minion_inner_id for minion in minions_in_task]}})

        return [
            minion.id
            for minion in await self.minion_service.get_list(
                query={'$and': queries} if queries else {},
                session=session,
                projection_model=EmptyModel,
            )
        ]

    async def fill_task_minions(
        self,
        task_id: PyObjectId,
        target_collection_id: PyObjectId,
        targeting: TargetingT | None = None,
        *,
        session: MongoAsyncClientSession | None = None,
        notify: bool = True,
    ) -> int:
        collection = await self.collections_service.get(query=target_collection_id, session=session)

        minion_ids = await self.__get_minions_by_targeting(
            task_id=task_id,
            target_collection=collection,
            targeting=targeting,
            session=session,
        )

        return await self._add_minions(task_id, minion_ids, session=session, notify=notify)

    async def _add_minions(
        self,
        task_id: PyObjectId,
        minion_ids: list[PyObjectId],
        *,
        session: MongoAsyncClientSession | None = None,
        notify: bool = True,
    ) -> int:
        if not minion_ids:
            return 0
        created_minions_ids = await self.task_minion_service.bulk_create(
            data=[
                self.minion_create_schema.model_validate({'obj_id': task_id, 'minion_inner_id': minion_id})
                for minion_id in minion_ids
            ],
            session=session,
            notify=notify,
        )

        return len(created_minions_ids)

    async def process(self, task_id: PyObjectId, *, session: MongoAsyncClientSession | None = None) -> None:
        async with self.rdb.lock(f'task-process-{task_id!s}'):
            logger.debug(f'Task process {task_id} started')

    async def create(
        self,
        data: InputT | dict[str, Any],
        *,
        session: MongoAsyncClientSession | None = None,
        notify: bool = True,
    ) -> PyObjectId:
        self._check_notify_session(session=session, notify=notify)
        if isinstance(data, dict):
            validated_data = self.input_schema.model_validate(data)
        else:
            validated_data = data

        async with get_mongo_session_with_transaction(session) as s:
            try:
                save_pillars_as_default = validated_data.save_pillars_as_default
                logger.debug(f'Save as default: {save_pillars_as_default}')
                creation_data, pillars = await self.__parse_input_create_schema(data=validated_data, session=s)
                await self._validate_create(validated_data, creation_data.target_collection_id, s)

                task_id = await self.repo.create(data=creation_data, session=s)
                task = await self.get(query=task_id, session=s)
                secret_pillar_names = None

                if task.task_template_id:
                    tpl = await self.task_template_service.get(query=task.task_template_id, session=s)
                    secret_pillar_names = tpl.secret_pillars

                if self.pillar_service and pillars:
                    await self.pillar_service.create_for_target(
                        tgt_type=self.pillar_tgt_type,
                        tgt_id=task.id,
                        task_template_id=task.task_template_id,
                        pillars=pillars,
                        secret_pillar_names=secret_pillar_names,
                        user=validated_data.user,
                        save_as_default=save_pillars_as_default,
                        session=s,
                    )

                await self.task_status_service.create(
                    data=self.status_create_schema.model_validate(
                        {'obj_id': task.id, 'type': self.status_code_type.created}
                    ),
                    session=s,
                )
                await self.fill_task_minions(
                    task_id=task.id,
                    target_collection_id=task.target_collection_id,
                    targeting=validated_data.targeting,
                    session=s,
                    notify=False,
                )
                if notify:
                    await self._notify(obj_id=task_id, action='create', session=s)
            except Exception:
                logger.exception('Error during task creation, aborting transaction')
                raise

        return task_id

    async def update(
        self,
        query: dict[str, Any] | PyObjectId,
        data: UpdateT | dict[str, Any],
        exclude_unset: bool = True,
        *,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
        notify: bool = True,
        expected_status: BaseTaskStatusCode | None = None,
    ) -> PyObjectId:
        """Return the matched id. Skip all writes if the expected status no longer matches."""
        task_ids, _ = await self.__update_tasks(
            query=query,
            data=data,
            exclude_unset=exclude_unset,
            bulk=False,
            expected_status=expected_status,
            operator=operator,
            session=session,
            notify=notify,
        )
        return task_ids[0]

    async def bulk_update(
        self,
        query: dict[str, Any] | PyObjectId,
        data: UpdateT | dict[str, Any],
        exclude_unset: bool = True,
        *,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
        notify: bool = True,
    ) -> list[PyObjectId]:
        task_ids, _ = await self.__update_tasks(
            query=query,
            data=data,
            exclude_unset=exclude_unset,
            bulk=True,
            operator=operator,
            session=session,
            notify=notify,
        )
        return task_ids

    def _status_change(
        self,
        task: ShortT,
        new_status: BaseTaskStatusCode | None,
        data: dict,
        fields: set[str],
    ) -> BaseTaskStatusCreateSchema | None:
        if not new_status:
            return self._status_after_edit(task, fields)
        if task.status.type == new_status:
            return None
        if new_status == self.status_code_type.stopped:
            # A PATCH may have resolved a conflict after the watcher read the policy.
            if task.status.type != self.status_code_type.stopping:
                return None
            data = task.status.data
        return self.status_create_schema.model_validate({'obj_id': task.id, 'type': new_status, 'data': data})

    async def _get_tasks_for_update(
        self, query: dict[str, Any] | PyObjectId, *, bulk: bool, session: MongoAsyncClientSession | None
    ) -> list[ShortT]:
        if not bulk:
            return [await self.get(query=query, session=session, projection_model=self.short_schema)]
        task_query = {'_id': query} if isinstance(query, PyObjectId) else query
        return await self.get_list(query=task_query, session=session, projection_model=self.short_schema)

    def _check_field_rename(self, data: dict[str, Any], operator: MongoUpdateOperator) -> None:
        if operator != MongoUpdateOperator.rename:
            return

        # A rename can write a protected field without naming it as a key in the update.
        if self.transactional_fields.intersection(data) or self.transactional_fields.intersection(data.values()):
            msg = 'Cannot rename fields that require transactional validation'
            raise SaltBoxValidationException(msg)

    @asynccontextmanager
    async def _update_lock(self, data: dict[str, Any], session: MongoAsyncClientSession | None) -> AsyncIterator[None]:
        yield

    async def __update_tasks(
        self,
        query: dict[str, Any] | PyObjectId,
        data: UpdateT | dict[str, Any],
        exclude_unset: bool = True,
        *,
        bulk: bool,
        expected_status: BaseTaskStatusCode | None = None,
        operator: MongoUpdateOperator = MongoUpdateOperator.set,
        session: MongoAsyncClientSession | None = None,
        notify: bool = True,
    ) -> tuple[list[PyObjectId], bool]:
        self._check_notify_session(session=session, notify=notify)
        if not isinstance(data, dict):
            update_data = data.model_dump(exclude={'id'}, exclude_unset=exclude_unset)
            provided_fields = data.model_fields_set
            new_status = data.status
            status_data: dict[str, Any] = {}
        else:
            update_data = data.copy()
            new_status = update_data.pop('status', None)
            status_data = update_data.pop('status_data', None) or {}
            provided_fields = set(update_data)

        self._check_field_rename(update_data, operator)
        save_one = super().update
        save_many = super().bulk_update

        async def save(s: MongoAsyncClientSession | None) -> tuple[list[PyObjectId], bool]:
            tasks = await self._get_tasks_for_update(query, bulk=bulk, session=s)
            if not tasks:
                return [], False

            if expected_status is not None and tasks[0].status.type != expected_status:
                task = tasks[0]
                logger.debug(
                    'Skipping transition for %s: expected %s, found %s', task.id, expected_status, task.status.type
                )
                return [task.id], False

            task_ids = [task.id for task in tasks]
            await self._validate_update(tasks, update_data, s)

            status_changes = [
                change
                for task in tasks
                if (change := self._status_change(task, new_status, status_data, provided_fields))
            ]

            if bulk:
                updated_ids = await save_many(
                    query={'_id': {'$in': task_ids}},
                    data=update_data.copy(),
                    operator=operator,
                    session=s,
                    notify=notify,
                )
            else:
                updated_id = await save_one(
                    query=task_ids[0], data=update_data.copy(), operator=operator, session=s, notify=notify
                )
                updated_ids = [updated_id]

            if status_changes:
                await self.task_status_service.bulk_create(data=status_changes, session=s)

            return updated_ids, True

        needs_transaction = (
            expected_status is not None or new_status is not None or bool(self.transactional_fields & provided_fields)
        )
        if not needs_transaction:
            updated_ids, saved = await save(session)
        else:
            # Keep the lock across all attempts, including retries with a fresh snapshot.
            async with self._update_lock(update_data, session):
                if session is None:
                    updated_ids, saved = await transact(lambda tx: save(tx.session))
                else:
                    async with get_mongo_session_with_transaction(session) as current:
                        updated_ids, saved = await save(current)

        if saved and 'ttl_jobs' in provided_fields:
            await self.__set_active_task_jobs_ttl(updated_ids, ttl=update_data['ttl_jobs'])

        return updated_ids, saved

    async def __set_active_task_jobs_ttl(self, task_ids: list[PyObjectId], ttl: int | None) -> None:
        for task_job in await self.__get_active_task_jobs(task_ids):
            await self.job_service.set_ttl(job_id=task_job.id, ttl=ttl, minions=[])

    async def __get_active_task_jobs(
        self, task_ids: list[PyObjectId], session: MongoAsyncClientSession | None = None
    ) -> list[EmptyModel]:
        return await self.job_service.get_list(
            query={
                'source.type': self.object_channel,
                'source.id': {'$in': [str(task_id) for task_id in task_ids]},
                'status': {'$nin': [JobStatus.finished, JobStatus.launch_error]},
            },
            limit=0,
            skip=0,
            projection_model=EmptyModel,
            session=session,
        )

    async def run(self, query: dict[str, Any] | PyObjectId, force: bool = False) -> bool:
        task = await self.get(query=query, projection_model=self.short_schema)
        self._validate_run(task)

        if (
            task.status and task.status.type in [self.status_code_type.created, self.status_code_type.stopped]
        ) or force:
            _, saved = await self.__update_tasks(
                query=task.id,
                bulk=False,
                expected_status=None if force else task.status.type,
                data={'status': self.status_code_type.running, 'status_data': {'reason': TaskRunReason.started}},
            )
            return saved
        return False

    async def stop(
        self,
        query: dict[str, Any] | list[PyObjectId] | PyObjectId,
        reason: TaskStopReason = TaskStopReason.user,
        session: MongoAsyncClientSession | None = None,
    ) -> list[PyObjectId]:
        task_query: dict[str, Any]
        if isinstance(query, list):
            task_query = {'_id': {'$in': query}}
        elif isinstance(query, PyObjectId):
            task_query = {'_id': query}
        else:
            task_query = query

        codes = self.status_code_type
        stoppable_codes = [code for code in codes.get_active_codes() if code != codes.stopping]
        active_task_query = {'$and': [task_query, {'status.type': {'$in': stoppable_codes}}]}

        async with get_mongo_session_with_transaction(session) as s:
            tasks = await self.get_list(query=active_task_query, session=s, projection_model=EmptyModel)
            if not tasks:
                return []

            task_ids = [task.id for task in tasks]
            job_ids = [job.id for job in await self.__get_active_task_jobs(task_ids, session=s)]

            await self.job_service.stop_job(job_ids, session=s)
            await self.task_minion_service.bulk_update(
                query={'obj_id': {'$in': task_ids}, 'status': self.task_minion_service.status_code_type.busy},
                data={'status': self.task_minion_service.status_code_type.pending},
                session=s,
            )
            await self.bulk_update(
                query={'_id': {'$in': task_ids}},
                data={'status': self.status_code_type.stopping, 'status_data': {'reason': reason}},
                session=s,
            )
        return task_ids

    async def restart_failed(self, obj_id: PyObjectId, body: RestartFailedBody) -> int | None:
        async with get_mongo_session_with_transaction() as session:
            obj = await self.get(query=obj_id, projection_model=self.short_schema, session=session)
            self._validate_run(obj)
            if not obj.status or obj.status.type == self.status_code_type.stopping:
                return None

            codes = self.task_minion_service.status_code_type
            query: dict[str, Any] = {'obj_id': obj_id, 'status': codes.failed}
            if body.minions_by_tgt:
                query['$or'] = [
                    {'minion_id': target.minion_id, 'master': target.salt_master} for target in body.minions_by_tgt
                ]
            if body.minions_by_ids:
                query['minion_inner_id'] = {'$in': body.minions_by_ids}

            restarted = await self.task_minion_service.bulk_update(
                query=query, data={'status': codes.pending, 'check_unactive_last_job_dt': None}, session=session
            )
            await self.update(
                query=obj_id,
                data={'status': self.status_code_type.running, 'status_data': {'reason': TaskRunReason.resumed}},
                session=session,
            )
        if not restarted and obj.status.type == self.status_code_type.running:
            return None
        return len(restarted)

    async def get_task_statuses(self, task_ids: list[PyObjectId]) -> dict[PyObjectId, BaseTaskStatusCode]:
        if not task_ids:
            return {}

        tasks = await self.get_list(
            query={'_id': {'$in': task_ids}},
            projection_model=self.short_schema,
        )

        return {task.id: task.status.type for task in tasks}
