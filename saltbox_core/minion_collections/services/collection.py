from contextlib import nullcontext
from typing import Annotated, Any, ClassVar, TypeVar, overload
from uuid import uuid4

from fastapi import Depends
from pydantic import BaseModel, TypeAdapter
from pymongo.asynchronous.client_session import AsyncClientSession as MongoAsyncClientSession
from redis.asyncio import Redis
from slugify import slugify

from saltbox_core.minion_collections.exceptions import (
    DuplicateChildCollectionTitleException,
    InvalidParentCollectionException,
)
from saltbox_core.minion_collections.repositories.collection import CollectionRepository, get_collection_repository
from saltbox_core.minion_collections.schemas.collection import (
    CollectionCreateSchema,
    CollectionFlatListItemSchema,
    CollectionModel,
    CollectionOrderNodeSchema,
    CollectionTreeNodeSchema,
    CollectionUpdateSchema,
)
from saltbox_core.minion_collections.services import collection_audit
from saltbox_core.utilities.redis_cache import CustomRedisCache
from saltbox_sdk.db.mongo.config import get_mongo_session_with_transaction
from saltbox_sdk.db.mongo.schemas_base import IDMixin, PyObjectId, SortOrder
from saltbox_sdk.db.mongo.transaction import get_managed_transaction
from saltbox_sdk.db.redis.config import get_redis
from saltbox_sdk.fastapi_utils.middlewares import get_audit_ctx
from saltbox_sdk.serivces.mongo_base_service import MongoBaseService
from saltbox_sdk.utilities.tree import iter_bfs

_EXECUTION_ORDER = TypeAdapter(dict[PyObjectId, int])

ProjectionModel = TypeVar('ProjectionModel', bound=BaseModel)


class CollectionService(
    MongoBaseService[CollectionRepository, CollectionModel, CollectionCreateSchema, CollectionUpdateSchema]
):
    TREE_SORT: ClassVar[dict[str, SortOrder]] = {'order': SortOrder.ASC, 'created': SortOrder.DESC}

    def __init__(self, collection_repository: CollectionRepository, rdb: Redis) -> None:
        super().__init__(collection_repository)
        self._order_cache = CustomRedisCache(rdb, namespace='collections', ttl=60)

    @overload
    async def get_by_slug(
        self,
        slug: str,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> CollectionModel: ...

    @overload
    async def get_by_slug(
        self,
        slug: str,
        *,
        session: MongoAsyncClientSession | None = None,
        projection_model: type[ProjectionModel],
    ) -> ProjectionModel: ...

    async def get_by_slug(
        self,
        slug: str,
        *,
        session: MongoAsyncClientSession | None = None,
        projection_model: type[ProjectionModel] | None = None,
    ) -> CollectionModel | ProjectionModel:
        if projection_model:
            return await self.repo.get(query={'slug': slug}, projection_model=projection_model, session=session)
        return await self.repo.get(query={'slug': slug}, session=session)

    async def _load_execution_order(self) -> dict[PyObjectId, int]:
        tree = await self.get_tree(
            projection_model=CollectionOrderNodeSchema, sort={**self.TREE_SORT, '_id': SortOrder.ASC}
        )
        return {node.id: rank for rank, node in enumerate(iter_bfs(tree, lambda node: node.children))}

    async def get_execution_order(self, *, use_cache: bool = True) -> dict[PyObjectId, int]:
        if not use_cache:
            return await self._load_execution_order()

        return await self._order_cache.get_or_load('execution_order', self._load_execution_order, _EXECUTION_ORDER)

    async def _invalidate_order(self) -> None:
        await self._order_cache.invalidate('execution_order')

    def _invalidate_order_on_commit(self, session: MongoAsyncClientSession) -> None:
        if tx := get_managed_transaction(session):
            tx.on_commit(self._invalidate_order)

    async def get_by_id_or_slug(self, collection_id: PyObjectId | None, slug: str | None) -> CollectionModel:
        if collection_id is not None:
            return await self.get(query=collection_id)

        return await self.get(query={'slug': slug})

    async def update_by_slug(
        self,
        slug: str,
        data: CollectionUpdateSchema,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> CollectionModel:
        context = collection_audit.operation('update', slug) if get_audit_ctx() is not None else nullcontext()
        async with context as event, get_mongo_session_with_transaction(session) as s:
            self._invalidate_order_on_commit(s)
            collection = await self.get_by_slug(slug=slug, session=s)
            if event is not None:
                event.resource_id = collection.id
            descendants_ids = await self.repo.get_descendants_ids(target=collection.id, include_self=False, session=s)
            descendants_collections = await self.get_list(
                query={'_id': {'$in': descendants_ids}}, session=s, projection_model=CollectionModel
            )
            descendants_slugs = [descendant.slug for descendant in descendants_collections]

            if data.parent_slug == slug or data.parent_slug in descendants_slugs:
                raise InvalidParentCollectionException()

            if data.parent_slug is not None and data.parent_slug != collection.parent_slug:
                parent_collection = await self.get_by_slug(slug=data.parent_slug, session=s)
                new_parent_id: PyObjectId | None = parent_collection.id
            else:
                new_parent_id = collection.parent_id

            if new_parent_id is not None:
                siblings = await self.repo.get_children(
                    target=new_parent_id,
                    projection_model=CollectionModel,
                    session=s,
                )
                sibling_titles = {child.title for child in siblings if child.id != collection.id}
                if data.title in sibling_titles:
                    raise DuplicateChildCollectionTitleException()

            obj_id = await self.update(
                query={'slug': slug},
                data={**data.model_dump(exclude={'parent_slug'}), 'parent_id': new_parent_id},
                session=s,
            )

            updated = await self.get(query=obj_id, session=s)
            if event is not None:
                event.body = updated
            return updated

    async def delete_by_slug(
        self,
        slug: str,
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> int:
        async with get_mongo_session_with_transaction(session) as s:
            self._invalidate_order_on_commit(s)
            return await self.delete(query={'slug': slug}, session=s)

    async def move(
        self,
        *,
        target_id: PyObjectId,
        parent_id: PyObjectId,
        insert_before_id: PyObjectId | None = None,
        session: MongoAsyncClientSession | None = None,
    ) -> PyObjectId:
        async with get_mongo_session_with_transaction(session) as s:
            self._invalidate_order_on_commit(s)
            return await self.repo.move(
                target_id=target_id,
                parent_id=parent_id,
                insert_before_id=insert_before_id,
                session=s,
                sort=self.TREE_SORT,
            )

    async def get_tree(
        self,
        query: dict[str, Any] | None = None,
        *,
        session: MongoAsyncClientSession | None = None,
        projection_model: type[ProjectionModel],
        children_field_name: str = 'children',
        sort: dict[str, SortOrder] | None = None,
    ) -> list[ProjectionModel]:
        return await self.repo.get_tree(
            query=query,
            projection_model=projection_model,
            children_field_name=children_field_name,
            session=session,
            sort=sort,
        )

    async def get_available_tree(
        self,
        opa_query: dict[str, Any],
        *,
        only_available: bool = True,
        collection_ids: list[PyObjectId] | None = None,
    ) -> list[CollectionTreeNodeSchema]:
        member_ids = set(collection_ids or [])
        query = opa_query if only_available else {}
        available_ids = None
        if not only_available and opa_query:
            available_ids = {node.id for node in await self.repo.get_list(opa_query, projection_model=IDMixin)}

        nodes = await self.repo.get_list(query=query, projection_model=CollectionTreeNodeSchema, sort=self.TREE_SORT)
        nodes_by_id = {node.id: node for node in nodes}
        tree: list[CollectionTreeNodeSchema] = []
        for node in nodes:
            node.is_member = node.id in member_ids
            node.is_available = available_ids is None or node.id in available_ids
            parent = nodes_by_id.get(node.parent_id) if node.parent_id is not None else None
            if parent is None:
                tree.append(node)
            else:
                parent.children.append(node)
        return tree

    async def create(
        self,
        data: CollectionCreateSchema | dict[str, Any],
        *,
        session: MongoAsyncClientSession | None = None,
    ) -> PyObjectId:
        if not isinstance(data, CollectionCreateSchema):
            data = CollectionCreateSchema.model_validate(data)
        async with get_mongo_session_with_transaction(session) as s:
            self._invalidate_order_on_commit(s)
            slug = slugify(data.title, separator='-', lowercase=True)
            while True:
                existing = await self.exists(query={'slug': slug}, session=s)
                if not existing:
                    break
                cleaned_slug = slugify(data.title, separator='-', lowercase=True)
                slug = f'{cleaned_slug}-{uuid4().hex[:8]}'

            return await super().create(data={**data.model_dump(exclude={'slug'}), 'slug': slug}, session=s)

    async def get_flat_list(self, search_str: str | None = None) -> list[CollectionFlatListItemSchema]:
        collections = await self.repo.get_flat_list(search_str)

        return [CollectionFlatListItemSchema.model_validate(collection) for collection in collections]

    async def get_root_collection_id(self) -> PyObjectId:
        root_collection = await self.get_by_slug(slug='root')
        return root_collection.id


def get_collection_service(
    collection_repository: Annotated[CollectionRepository, Depends(get_collection_repository)],
    rdb: Annotated[Redis, Depends(get_redis)],
) -> CollectionService:
    return CollectionService(collection_repository, rdb)
