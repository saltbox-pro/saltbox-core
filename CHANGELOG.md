# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [x.x.x] - YYYY-MM-DD

### Added
- Store the latest confirmed configuration for each accepted controller.
  Send audit events when settings are saved, external changes are detected,
  or an attempt to apply settings completes.
- Add client collection trees, optional availability filtering, and per-node availability flags.
- Reuse bounded parent results when synchronizing collection trees from roots to leaves.
- Synchronize collections without activity dependencies every configurable number of dispatcher iterations.
- Store per-collection synchronization run history in Redis with six-hour field expiration (Redis 7.4+).
- Add collection membership intervals and periodic synchronization with renewable Taskiq execution locks.
- Add a dedicated membership queue and worker with per-collection tasks and independently scalable replicas.

- Tasks and task minions: filter by template title and description (`task_template.title`, `task_template.description`);
  multilanguage template fields match a plain string or per-language values.
- Minions: `is_never_active` and `is_not_active` flags computed in MongoDB
  from `last_activity` and the `MINION_INACTIVE_PERIOD` setting (90 seconds by
  default), returned by minion endpoints and available in the filter schema.
- Masters, tasks: `never_active_minions_count` and `not_active_minions_count`
  in `/api/masters` and `POST /api/tasks/targeting/masters` responses.
- Minion filters: `group` (`collection` / `general` / `grains` / `extra`) and
  `extra_category` (`source`, `name`) for extra data fields in `/filters/schema`.
- Minions: `POST /api/minions` creates a minion by `minion_id` and `master`
  (master must exist), policy `core.minions.create`.
- Minions: `PATCH /api/minions/{mid}` changes `minion_id` and/or `master` of a
  minion that has never been active, policy `core.minions.update`.
- Minions: `POST /api/minions/merge` merges a never active minion (`source_id`)
  into another one (`target_id`) within `collection_slug` and deletes it. Extra
  data is taken by `extra_data_strategy` (`merge` / `use_source` /
  `use_target`), conflicts in single item categories by `conflict_strategy`
  (`error` / `use_source` / `use_target`). Policy `core.minions.merge`.
- Extra data: `on_unknown_minion=create` in `POST /api/extra-data/items/import`
  creates never active minions for unknown rows (master must exist, created
  minions must match the collection), `created_minions_count` in the response.
- Minions: unknown minions from presence, new job and job return events are
  created, and `grains.items` is requested from created minions and from minions
  that have never been active or have no grains, unless such a request is
  already starting or running.
- Jobs: `AUTO_GRAINS_REQUEST_TTL` setting (300 seconds by default), the TTL of
  automatic `grains.items` jobs.
- Jobs: `AUTO_PILLAR_REFRESH_TTL` setting (300 seconds by default), the TTL of
  automatic `saltutil.refresh_pillar` jobs.

### Changed

- uv-based Docker image and CI pipline. Image size reduced.
- Minions: list endpoint moved from `POST /api/minions` to
  `POST /api/minions/list`.
- Minion filters: legacy `extra.static.*` and `extra.aggregated.*` keys are
  no longer supported, stored collection, task template and task queries are
  migrated to `extra.<source>.<name>.<field>`; `extra` removed from the filter
  schema.
- Minions: `last_activity` is set from the backend time when a presence or
  job return event is processed instead of the Salt master event stamp.
- Jobs: automatic `grains.items` jobs (on minion start and for minions created
  from events, never active or without grains) get source `{type: system, id: auto_grains_request}` and the
  `AUTO_GRAINS_REQUEST_TTL` TTL. The `source_asc` index of jobs is replaced by
  `source_status_asc` (`source.type`, `source.id`, `status`).

### Fixed

- Allow a follow-up notification before reading its document while serializing execution for the same unique key.
  Preserve the destination queue when deferring notifications and retain retries after enqueue lock release.

- Minions: corrected the grains wildcard index from `grain.$**` to `grains.$**`; existing indexes are repaired by
  migration (SBX-1018).
- Tasks and task minions: negative filters by multilanguage template title/description now exclude matches in any
  language.
- Jobs: a job stuck in `starting` after its TTL becomes `launch_error` with
  `launch_error_type` `expired` (task minions of task jobs are failed). The
  job is not removed from the master queue yet.
- Minions: a minion that got a pillar with render errors (e.g. it connected
  while Core was unavailable) no longer fails every state run until a manual
  pillar refresh. `saltutil.refresh_pillar` (source
  `{type: system, id: auto_pillar_refresh}`) is requested on minion start and
  when a job return reports `Pillar failed to render`, unless such a refresh is
  already starting or running.
- HTTP 500 on parallel first requests after restart caused by a race in the
  SDK Mongo client initialization (SDK updated).
- Mongo client is closed on shutdown of the HTTP API, TaskIQ workers,
  FastStream apps, watchers and module init.
- Jobs watcher, tasks watcher and salt buffer manager stop on SIGTERM and
  close their resources instead of being killed after the stop timeout.
- Minions: grains event sets `last_activity`, so a minion that sent grains is
  no longer treated as never active.
- Minions: deleting a minion also deletes its task minions and its entries in
  aggregated extra data records, so tasks no longer wait for deleted minions.

## [0.4.0] - 2026-10-13

### Added

- Tasks: `POST /api/tasks/targeting/masters` endpoint returning masters with
  the number of minions matched by task targeting (collection, query, minions,
  optional task template), and `core.tasks.targeting` OPA policy.
- Extra data subsystem for minions and collections: categories with `title`,
  `description`, `icon` and `is_single_item`, category field actions, manual
  add/edit, aggregation, list endpoints, CSV/manual export, event-bus
  ingestion and validation.
- Collections: `order` field, `POST /api/collections/move` endpoint with
  sorting by `order`/`created`, and `core.collections.move` OPA policy.
- Tasks: TTL support and refactored lifespan handling, `blocked`/`unreachable`
  minion counts, ordered policy launch and policy grouping by collection on
  the minion policies endpoint.
- Tasks: `POST /api/tasks/{tid}/minions/export` endpoint streaming task
  minion results (minion ID, master, status, runs count, start/finish
  datetime) to CSV without pagination.
- Filters: `POST /api/filters/unique-extra-values` endpoint returning unique
  values of an extra data category field (static and aggregated) with minion
  counts, and `core.filters.unique_extra_values` OPA policy.
- `duration_ms` field on job returns.
- `minions_count` field on masters.
- Ping endpoint to communicate with masters.
- Source update functionality and new operation IDs for source action
  endpoints.
- Task templates: raw-source create schema/router, localized (`dict[str, str]`) description fields, separate schema file
  parsing.
- New Salt execution modules: Puppet, Ansible; `file.find` function in cmdmod.
- Data migrations: backfill empty `source` field on job/job_return/task, drop
  legacy `task_templates` with `repo_id`, single-type extra data fields
  migration.
- Filters: `collection` field to filter minions by collections slugs with
  `$in`/`$nin` operators, including in collection queries; added to
  `GET /api/filters/schema` with `caseSensitive` flag.
- Collections: validation of `collection` filters in collection queries on
  create, update and move (referenced collections must exist, references and
  parents must not form a cycle); deletion of collections referenced by other
  collections is rejected with 409.
- Collections: `POST /api/collections/flat-list` endpoint returning all
  collections of the system (`id`, `slug`, `title`, `description`,
  `parent_id`) to any authenticated user regardless of permissions, sorted
  by title, with `search` by slug, title and description.
- Extra data: `POST /api/extra-data/items/export` endpoint streaming extra data
  items of a collection to CSV one row per item (`minion_id`, `master`,
  category fields, `updated_at`).
- Extra data: `POST /api/extra-data/items/import` endpoint importing manual
  extra data items from a CSV file of the export format into minions of a
  collection with `append`/`replace` mode and `error`/`skip` handling of
  unknown minions; the whole file is validated before writing, items are
  written in a MongoDB transaction.

### Changed

- Collections create, update, move and delete run in a MongoDB transaction;
  move logic moved to the SDK tree repository.
- SDK updated to support multiple MongoDB hosts, fix collections tree
  sorting and `get_tree()`, fix additional grains, and other SDK contract
  updates.
- Minion export endpoint now streams the response (`StreamResponse`) instead
  of buffering it; `extra` field excluded from minion CSV export.
- Optimized extra data retrieval/ordering for minions and collections, and
  minion delete.
- Removed multitype support from extra data fields in favor of single-type
  fields.
- Filters: `POST /api/filters/unique-grain-values` now runs a single paginated
  aggregation, counts each minion once per value, sorts stably by count and
  value, detects list/dict grains from the grains schema and returns an empty
  result instead of an error for unknown or unsupported fields.
- Increased Redis lock TTL for task synchronization to 300s.
- Local source title/description are now translated.
- Job service: default `kwargs` in job data validation, `mods` set for
  `state.apply` when `template_id` is present, template source ID
  aggregation.
- CI: added lint and pytest GitHub Actions jobs, GitHub PR / GitLab MR sync
  automation.

### Fixed

- Extra data: fixed random ordering, fixed minions filtering by datetime,
  fixed collection retrieval indexes/query, fixed receiving extra data from
  source.
- Collections sorting bug on move.
- Job returns: fixed handling on race condition, fixed datetime conversion
  and logging, now records `args`/`kwargs` received from Salt.
- Fixed getting job by JID (mongo id or JID + salt-master pair).
- Fixed blocking task/policy on minion, fixed locking task minions, fixed
  ping of inactive task minions.
- Task statuses and task minions endpoints now use `core.tasks.read` policy
  instead of `core.tasks.list`, which denied them to non-admin users.
- Fixed loading migrations.
- Fixed property validation in Puppet and Cmdmod schemas, `TaskTemplateShort`
  title type, template update from raw source, file suffix detection, secret
  pillars, deprecated `get_validated_data` usage.

### Removed

- Unused user settings endpoints and related router imports.
- `job_schemas` module, superseded by refactored schemas.

## [0.3.0] - 2026-07-10

### Added

- New task templates module with end-to-end source and template management (local/URL/archive sources, mounted repos,
  SSHFS file operations, schema endpoints, bootstrap stage, and TaskIQ background workflows)
- Minion extra data subsystem: categories, list endpoints, aggregation, filtering, and event bus ingestion
- POST endpoints for job returns export in table and CSV formats
- Collection description field
- Redis masters bus helper for master-scoped pub/sub messaging

### Changed

- Refactored broker/message lifecycle to ensure proper broker initialization before handling and sending messages
- Refactored minion collections structure with dedicated repositories, services, and schemas
- Updated SDK dependencies and aligned related contracts
- Updated template/source policies and pillar working schema handling
- Updated CI pipeline: reusable Python setup and bump-version stage

### Fixed

- Fixed minion extra data collection from event bus
- Fixed template field validation and regex constraints
- Removed unused orchestrator dependency from routes
- Stabilized tests and linting configuration

## [0.2.1] - 2026-05-21

### Added

- Salt key management: list, accept, reject and delete keys; auto-delete salt key on minion removal
- Paginated response schema for salt keys list endpoint
- TaskIQ workers with named queue support; separate worker processes per queue
- Dedicated job return data endpoint; remove `data` field from job returns list response
- `JobReturnNotifySchema` for serializing job return event-bus notify messages
- `display_name` field to pillar target schemas
- Bulk delete minions endpoint
- MongoDB index on job returns for aggregations by `source` and `tgt`
- Extend Redis pub/sub channel name with master ID
- Initialize TaskIQ broker in Redis faststream app and in migration startup
- RabbitMQ and Redis credentials stub envs to test environment
- Fix missing `TaskTemplateExcludeSlsSchema` fields (hotfix)

### Changed

- Refactor services and repos to use `create`/`update` without `projection_model` argument; adopt `bulk_create`/
  `bulk_update` across tasks, collections and minions
- Optimize job creation and job return processing; tune MongoDB projections in salt event handlers
- Move task-filling notification to a dedicated TaskIQ task
- Split job return arguments from Salt into separate `args` and `kwargs` fields
- Replace hardcoded `rabbitmq_url` in `Settings` with `RABBIT_SETTINGS.url` from SDK
- Rename TaskIQ queue `queue_fail` → `queue_common`
- Update schemas and types across jobs, tasks, pillars, masters, collections and settings for new SDK contract
- Replace `functools.partial` monkey-patching with `_App` subclass override for `openapi()` in `main.py`
- Update SDK dependency version (multiple commits)

### Fixed

- Fix and optimize filling tasks by minions
- Fix `batch_size` usage in tasks
- Fix creating job returns for missed clients
- Fix pushing back failed salt events to buffer; add smart TaskIQ task retry
- Fix catching exceptions on task create
- Fix `bulk_create` on duplicate or empty data via SDK update
- Fix MongoDB aggregation pipeline preparation

## [0.2.0] - 2026-04-06

### Added

- Initial database migrations.
- Support for job/state execution for minion `v3005.1`.
- Job timeout support.
- `extra_pillarenv` support in job creation.
- `launch_error_type` field in jobs list response.
- Aggregated minion statistics in jobs via `minions_count`.
- WebSocket notifications for task minion create/update/delete events.

### Changed

- Job statuses updated:
    - `in_queue` → `starting`
    - `started` → `running`
    - `error` → `launch_error`
    - removed `waiting_returns`
- Renamed job field `error_type` to `launch_error_type`.
- Collections list endpoint now uses `POST` with body payload mixins.
- List endpoints switched to a universal response format.
- Task template list endpoint moved to `/list`.
- Task template description model updated:
    - removed `full_description`
    - `short_description` renamed to `description`
    - added localized `dict[str, str]` support for descriptions
- Pillar API and internal structure refactored:
    - deprecated pillar modules/services removed
    - Pillar v2 became the primary implementation
    - updated router prefixes and related schemas/policies
- Improved pillar handling and schema definitions.
- Optimized task creation and related DB queries.
- Added/updated MongoDB indexes for jobs, task minions, and related entities.
- Updated SDK/dependency versions for Mongo query and aggregation fixes.

### Fixed

- Task creation without template defaults.
- TTL assignment during task creation.
- Filling tasks by minions.
- Processing of job returns.
- Creating job returns for new jobs.
- Inventory collection from job returns.
- Repository lock release after repository deletion.
- Scheduler job/task creation issues and scheduler template paths.
- Incorrect list/status endpoint URLs.
- Mongo query preparation when values are `None`.
- Sorting task minions by `count_runs`.
- PEP 639 compatibility issues.
- Minor backend cleanup and argument passing issues.

## [0.1.2] - 2025-12-22

### Added

- Helpers for migrations
- Permissions for SSHFS
- Secured pillars (by GPG)

### Changed

- Minions list endpoint (removed `osfullname`, `cpu_model` and `mem_total`; added `saltversion`, `osfinger` and
  `efi_secure_boot`)

### Fixed

- Grains with aliases
- Job creation by tasks (when minion list is empty)

## [0.1.1] - 2025-11-15

### Added

- Cleanup AUX files not specified in existing SLS repo manifests.

### Changed

- Downloading AUX files not depends on `content-disposition` header.
- Manifest `sshfs_files` archive entry requires `unpack_as` field to contain an
  archive format string. `unpack` field is deprecated.

### Fixed

- Unmatched AUX file checksum if `checksum` in Manifest has upper-case letters.
- More collision-safe temporary file names while downloading.

## [0.1.0] - 2025-09-29

### Added

- Add `salt_master` to jobs
- Add allow restart failed task on tasks with status `stopped`
- Add GET endpoint to retrieve a minion by master ID and minion ID for master-scoped lookup.
- Add GitLab API client, routes and configuration (token, base URL, group ID) with dedicated exceptions.
- Add computed Task fields `total_minions` and `minions_count_by_status`.
- Add CSV export support for custom grains and update Grains schema field titles.
- Add unique index on collections for the (`parent_id`, `title`) pair and logging for index creation.
- Add `TaskCreateSchemaValidationException` to surface task create validation errors.
- Add `source` field to Task model.
- Add RabbitMQ-based event bus and support for syncing scheduler templates over the bus.
- Add initial Inventory persistence to MongoDB: polymorphic models, inventory prototypes, bulk_update_and_create,
  precise indices and signal-based extraction; make inventory fields optional and warn on ignored extra fields.
- Add FastAPI metrics export endpoint.
- Create default job template during repository initialization.

### Changed

- Add cooldown when creating jobs linked to task lifespan and refactor related task/job logic.
- Replace `get_httpx_async_client` with `HttpxClientSingletoneFactory` (singleton AsyncClient) and update authentication
  handling for HTTPX clients.
- Refactor job creation: trim whitespace in job data and add `user` and `returning` fields; set JobReturn.success based
  on retcode.
- Refactor task schemas and list endpoints: improved field titles, POST-based list filtering, filter schema endpoint and
  sortable get_list methods.
- Move faststream scheduler handlers to the SDK and refactor scheduler task creation/run flow.
- Refactor collection and OpenAPI configuration, simplify routers and improve OpenAPI integration for job and collection
  endpoints.

### Fixed

- Fix operation_id and OpenAPI/schema inconsistencies for filter and collection endpoints.
- Fix task creation path from scheduler and prevent stale minion data during Inventory updates.
- Fix CSV export error handling and correct inventory model/index issues causing broken hierarchy.
- Fix multiple tests and apply linter (ruff) fixes.
- Fix route parameter naming and other small API parameter bugs.

### Removed

- Remove `SaltBoxCrypt` implementation.
- Remove obsolete endpoints `jobs_list_cursor` and `job_create_sync`.

## [0.0.1] - 2025-05-16

## Added

- Initial version tag.
