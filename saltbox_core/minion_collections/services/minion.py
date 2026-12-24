from collections.abc import AsyncIterator
from datetime import datetime
from typing import Annotated, Any, get_args, get_origin, overload, override

from fastapi import Depends
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from pymongo.errors import BulkWriteError
from pymongo.errors import DuplicateKeyError as MongoDuplicateKeyError

from saltbox_core.minion_collections.exceptions import (
    MinionHasBeenActiveException,
    MinionMergeConflictException,
    MinionMergeIntoItselfException,
)
from saltbox_core.minion_collections.repositories.minion import MinionRepository, get_minion_repository
from saltbox_core.minion_collections.schemas.collection import CollectionModel
from saltbox_core.minion_collections.schemas.filter import UniqueValuesResponse
from saltbox_core.minion_collections.schemas.minion import (
    GrainsSchema,
    MinionCreateSchema,
    MinionExportSchema,
    MinionForGrainsRequestSchema,
    MinionMergeConflictStrategy,
    MinionMergeExtraDataStrategy,
    MinionModel,
    MinionTgtOnlySchema,
    MinionUpdateSchema,
)
from saltbox_core.minion_collections.utils.activity_filter import get_never_active_query
from saltbox_core.minion_collections.utils.unique_values import UniqueValueKind
from saltbox_core.monitoring.schemas.periods import HistoryViewSchema, HistoryWindowSchema
from saltbox_core.monitoring.services.presence import PresenceService, PresenceServiceDependency
from saltbox_core.utilities.audit import OperationResult
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.schemas_base import EmptyModel, PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import MongoTransaction, get_managed_transaction, transact
from saltbox_sdk.exceptions import DuplicateKeyException, ObjectNotFoundException
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService, ProjectionModel
from saltbox_sdk.utilities.helpers import utc_now

DUPLICATE_KEY_ERROR_CODE = 11000
JOINED_LIST_GRAINS = ['pythonversion', 'saltversioninfo']


def _get_grain_unique_value_kind(grain: str) -> UniqueValueKind:
    if grain in JOINED_LIST_GRAINS:
        return UniqueValueKind.JOINED_LIST

    field = next(
        (field for name, field in GrainsSchema.model_fields.items() if grain in (name, field.alias)),
        None,
    )
    if field is None:
        return UniqueValueKind.VALUE

    for field_type in get_args(field.annotation) or (field.annotation,):
        if field_type is list or get_origin(field_type) is list:
            return UniqueValueKind.LIST_ITEMS
        if field_type is dict or get_origin(field_type) is dict:
            return UniqueValueKind.DICT_KEYS

    return UniqueValueKind.VALUE


def _get_static_manual_categories(extra_static: dict[str, dict[str, list[dict[str, Any]]]]) -> set[tuple[str, str]]:
    categories: set[tuple[str, str]] = set()
    for source, items_by_name in extra_static.items():
        for name, items in items_by_name.items():
            for item in items:
                if not item.get('is_system'):
                    categories.add((source, name))

    return categories


class MinionService(MongoBaseService[MinionRepository, MinionModel, MinionCreateSchema, MinionUpdateSchema]):
    def __init__(self, repo: MinionRepository, presence: PresenceService) -> None:
        super().__init__(repo)
        self.presence = presence

    async def get_activity_history(
        self, mid: PyObjectId, collection: CollectionModel, window: HistoryWindowSchema
    ) -> HistoryViewSchema:
        async def read(tx: MongoTransaction) -> HistoryViewSchema:
            await self.get_in_collection(mid, collection, projection_model=EmptyModel, session=tx.session)
            return await self.presence.get_history(mid, window, tx.session)

        return await transact(read)

    async def _delete_records(self, ids: list[PyObjectId], session: MongoAsyncClientSession) -> int:
        deleted = await self.repo.delete_many({'_id': {'$in': ids}}, session=session)
        await self.repo.extra_data_repository.pull_all_minions_entries(ids, session=session)
        await self.repo.delete_task_and_policy_links(ids, session=session)
        await self.presence.forget(list(ids), session)
        return deleted

    @override
    async def delete(
        self, query: dict[str, Any] | PyObjectId, *, session: MongoAsyncClientSession | None = None
    ) -> int:
        return await self._delete(query, session, single=True)

    @override
    async def delete_many(self, query: dict[str, Any], *, session: MongoAsyncClientSession | None = None) -> int:
        return await self._delete(query, session, single=False)

    async def delete_by_ids(self, minion_ids: list[PyObjectId], *, audit_event: OperationResult | None = None) -> int:
        return await self._delete({'_id': {'$in': minion_ids}}, None, single=False, audit_event=audit_event)

    async def _delete(
        self,
        query: dict[str, Any] | PyObjectId,
        session: MongoAsyncClientSession | None,
        *,
        single: bool,
        audit_event: OperationResult | None = None,
    ) -> int:
        from saltbox_core.salt.tiq_tasks import delete_minion_salt_keys_task

        outer = get_managed_transaction(session)
        async with get_mongo_session_with_transaction(session) as current:
            if single:
                minions = [await self.get(query, session=current, projection_model=MinionTgtOnlySchema)]
            else:
                minions = await self.get_list(query, session=current, projection_model=MinionTgtOnlySchema)
            if not minions:
                return 0
            deleted_count = await self._delete_records([row.id for row in minions], current)

        async def delete_keys() -> None:
            for minion in minions:
                await delete_minion_salt_keys_task.kiq(minion_id=minion.minion_id, master_id=minion.master)  # type: ignore

        if outer:
            outer.on_commit(delete_keys)
            return deleted_count

        if audit_event is not None:
            audit_event.complete(changed=bool(deleted_count))
            if audit_event.resource_id is None:
                audit_event.details.update(minions=[str(row.id) for row in minions], deleted_count=deleted_count)
        try:
            await delete_keys()
        except Exception as exc:
            if audit_event is not None:
                audit_event.details.update(salt_key_cleanup='enqueue_failed', error_type=type(exc).__name__)
            raise
        return deleted_count

    async def update_never_active(
        self, minion_id: PyObjectId, collection: CollectionModel, data: dict[str, Any]
    ) -> None:
        queries: list[dict[str, Any]] = [{'_id': minion_id}, get_never_active_query()]
        if collection.full_query:
            queries.append(collection.full_query)

        try:
            await self.update(query={'$and': queries}, data=data)
        except ObjectNotFoundException:
            await self.get_in_collection(minion_id, collection, projection_model=EmptyModel)
            raise MinionHasBeenActiveException() from None
        except MongoDuplicateKeyError as e:
            if e.details and 'keyValue' in e.details:
                raise DuplicateKeyException(key_value=e.details['keyValue']) from None
            raise DuplicateKeyException(str(e)) from None

    async def merge(  # noqa: C901
        self,
        source_id: PyObjectId,
        target_id: PyObjectId,
        collection: CollectionModel,
        *,
        extra_data_strategy: MinionMergeExtraDataStrategy,
        conflict_strategy: MinionMergeConflictStrategy,
        session: MongoAsyncClientSession,
    ) -> None:
        if source_id == target_id:
            raise MinionMergeIntoItselfException()

        await self.get_in_collection(target_id, collection, projection_model=EmptyModel, session=session)
        await self.get_in_collection(source_id, collection, projection_model=EmptyModel, session=session)
        if not await self.repo.count({'$and': [{'_id': source_id}, get_never_active_query()]}, session=session):
            raise MinionHasBeenActiveException()

        extra_data_repo = self.repo.extra_data_repository

        if extra_data_strategy != MinionMergeExtraDataStrategy.USE_TARGET:
            source_static = await self.repo.get_static_extra_data(source_id, session=session)
            target_static = await self.repo.get_static_extra_data(target_id, session=session)
            target_manual = await extra_data_repo.get_minion_categories(target_id, is_system=False, session=session)
            target_manual |= _get_static_manual_categories(target_static)

            replaced: set[tuple[str, str]] = set()
            dropped: set[tuple[str, str]] = set()

            if extra_data_strategy == MinionMergeExtraDataStrategy.USE_SOURCE:
                replaced = target_manual
            else:
                source_manual = await extra_data_repo.get_minion_categories(source_id, is_system=False, session=session)
                source_manual |= _get_static_manual_categories(source_static)

                single_item_categories: set[tuple[str, str]] = set()
                for category in await extra_data_repo.extra_data_category_repository.get_list(
                    {'is_single_item': True}, session=session
                ):
                    single_item_categories.add((category.source, category.name))

                conflicts = single_item_categories & source_manual & target_manual
                if conflicts and conflict_strategy == MinionMergeConflictStrategy.ERROR:
                    raise MinionMergeConflictException([f'{source}.{name}' for source, name in sorted(conflicts)])
                if conflict_strategy == MinionMergeConflictStrategy.USE_SOURCE:
                    replaced = conflicts
                elif conflict_strategy == MinionMergeConflictStrategy.USE_TARGET:
                    dropped = conflicts

            items_by_category: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for source, items_by_name in target_static.items():
                for name, items in items_by_name.items():
                    if (source, name) in replaced:
                        items_by_category[(source, name)] = [item for item in items if item.get('is_system')]

            for source, items_by_name in source_static.items():
                for name, items in items_by_name.items():
                    if (source, name) in dropped:
                        continue
                    if (source, name) not in items_by_category:
                        items_by_category[(source, name)] = list(target_static.get(source, {}).get(name) or [])
                    items_by_category[(source, name)].extend(items)

            if items_by_category:
                await self.repo.set_static_extra_data_items(target_id, items_by_category, session=session)

            for source, name in sorted(replaced):
                await extra_data_repo.pull_minions_entries(source, name, [target_id], is_system=False, session=session)

            await extra_data_repo.move_minion_entries(
                source_id, target_id, excluded_categories=sorted(dropped), session=session
            )

        await self._delete_records([source_id], session)

    @overload
    async def get_by_master_and_id(self, master: str, minion_id: str) -> MinionModel: ...

    @overload
    async def get_by_master_and_id(
        self, master: str, minion_id: str, *, projection_model: type[ProjectionModel]
    ) -> ProjectionModel: ...

    async def get_by_master_and_id(
        self, master: str, minion_id: str, *, projection_model: type[ProjectionModel] | None = None
    ) -> MinionModel | ProjectionModel:
        query = {'master': master, 'minion_id': minion_id}

        if projection_model:
            return await self.get(query=query, projection_model=projection_model)
        else:
            return await self.get(query=query)

    async def get_in_collection(
        self,
        minion_id: PyObjectId,
        collection: CollectionModel | None,
        *,
        projection_model: type[ProjectionModel],
        session: MongoAsyncClientSession | None = None,
    ) -> ProjectionModel:
        query: dict[str, Any] = {'_id': minion_id}
        if collection is not None and collection.full_query:
            query = {'$and': [query, collection.full_query]}

        return await self.get(query=query, projection_model=projection_model, session=session)

    async def get_unique_grain_values(
        self, field: str, query: dict[str, Any], skip: int = 0, limit: int | None = None
    ) -> UniqueValuesResponse:
        if not field.startswith('grains.'):
            return UniqueValuesResponse(total=0, data=[])

        grain = field.removeprefix('grains.')
        total, data = await self.repo.get_unique_grain_values(
            query=await self.repo.__prepare_query__(query),
            grain=grain,
            kind=_get_grain_unique_value_kind(grain),
            skip=skip,
            limit=limit or 0,
        )

        return UniqueValuesResponse.model_validate({'total': total, 'data': data})

    async def get_unique_general_values(
        self, field: str, query: dict[str, Any], skip: int = 0, limit: int | None = None
    ) -> UniqueValuesResponse:
        kind = UniqueValueKind.DATE if field in ('last_activity', 'created', 'modified') else UniqueValueKind.VALUE
        total, data = await self.repo.get_unique_values(
            query=await self.repo.__prepare_query__(query),
            field=field,
            kind=kind,
            skip=skip,
            limit=limit or 0,
        )

        return UniqueValuesResponse.model_validate({'total': total, 'data': data})

    async def get_targeting_masters(
        self, query: dict[str, Any], sort: dict[str, SortOrder] | None = None
    ) -> list[dict[str, Any]]:
        return await self.repo.get_targeting_masters(query=await self.repo.__prepare_query__(query), sort=sort)

    async def process_presence(
        self, master_id: str, minions: list[str], *, stamp: datetime | None = None, full: bool = False
    ) -> None:
        await self.presence.observe(master_id, stamp or utc_now(), minions, full=full)

    async def create_missing(
        self, master_id: str, minion_ids: list[str], *, require_accepted: bool = False
    ) -> tuple[list[str], list[str]]:
        if require_accepted and not await self.presence.masters.get_accepted(master_id):
            return [], []
        minions = await self.get_list(
            {'master': master_id, 'minion_id': {'$in': minion_ids}}, projection_model=MinionForGrainsRequestSchema
        )

        existing_ids = {minion.minion_id for minion in minions}
        existing_ids_needing_grains = [
            minion.minion_id for minion in minions if minion.last_activity is None or minion.grains.id is None
        ]
        created_ids = [name for name in dict.fromkeys(minion_ids) if name not in existing_ids]
        if not created_ids:
            return [], existing_ids_needing_grains

        minions_to_create = [
            MinionCreateSchema(minion_id=name, master=master_id, grains=GrainsSchema()) for name in created_ids
        ]
        try:
            await self.repo.create_many(minions_to_create, ordered=False)
        except BulkWriteError as e:
            for error in e.details['writeErrors']:
                if error['code'] != DUPLICATE_KEY_ERROR_CODE:
                    raise
            skipped = {error['index'] for error in e.details['writeErrors']}
            created_ids = [name for i, name in enumerate(created_ids) if i not in skipped]

        return created_ids, existing_ids_needing_grains

    async def process_grains(
        self, master_id: str, minion_id: str, grains: dict[str, Any], *, registered: bool = False
    ) -> None:
        # Salt reports a flag when no gateway address is available. Keep the raw job return intact.
        if isinstance(grains.get('ip4_gw'), bool):
            grains = {**grains, 'ip4_gw': None}
        validated = GrainsSchema.model_validate(grains).model_dump(by_alias=True)
        if registered:
            if await self.presence.masters.get_accepted(master_id):
                await self.repo.update_registered_grains(master_id, minion_id, validated)
            return
        try:
            await self.update(
                query={'master': master_id, 'minion_id': minion_id},
                data={'grains': validated, 'last_activity': utc_now()},
            )
        except ObjectNotFoundException:
            minion_obj = {
                'minion_id': minion_id,
                'master': master_id,
                'grains': grains,
                'last_activity': utc_now(),
            }
            await self.create(data=MinionCreateSchema.model_validate(minion_obj).model_dump(by_alias=True))

    async def get_export_columns(self, query: dict[str, Any] | None) -> list[str]:
        grains_keys = await self.repo.get_grains_keys(query)

        return [name for name in MinionExportSchema.model_fields if name != 'grains'] + [
            f'grains.{key}' for key in grains_keys
        ]

    async def iter_export_rows(
        self,
        query: dict[str, Any] | None,
        skip: int = 0,
        limit: int = 0,
        sort: dict[str, SortOrder] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        async for minion in self.iter_list(query, limit, skip, sort=sort, projection_model=MinionExportSchema):
            row = minion.model_dump(exclude={'grains'})
            for key, value in minion.grains.model_dump(by_alias=True).items():
                row[f'grains.{key}'] = value

            yield row


def get_minion_service(
    repo: Annotated[MinionRepository, Depends(get_minion_repository)],
    presence: PresenceServiceDependency,
) -> MinionService:
    return MinionService(repo, presence=presence)


MinionServiceDependency = Annotated[MinionService, Depends(get_minion_service)]
