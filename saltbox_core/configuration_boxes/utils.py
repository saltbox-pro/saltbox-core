from dataclasses import dataclass
from io import BytesIO
from typing import Any, Self

from pydantic import TypeAdapter, ValidationError
from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError
from ruamel.yaml.reader import ReaderError

from saltbox_core.configuration_boxes.exceptions import (
    ConfigurationBoxStorageException,
    ConfigurationBoxValidationException,
    StateNameConflictException,
)
from saltbox_core.configuration_boxes.schemas.file import (
    DESCRIPTION_SUFFIX,
    PathProjectionSchema,
    TreeEntrySchema,
    WorkingCopyPath,
)

MANIFEST = 'manifest.yaml'
SLS_SUFFIX = '.sls'
_WORKING_COPY_PATH = TypeAdapter(WorkingCopyPath)


@dataclass(frozen=True)
class TemplatePath:
    _stem: str

    @classmethod
    def from_name(cls, file_name: str, directory: str | None = None) -> Self:
        if not file_name.strip() or '/' in file_name or '.' in file_name:
            msg = 'file_name: expected a name without a directory or extension'
            raise ConfigurationBoxValidationException(msg)
        path = cls(f'{directory}/{file_name}' if directory is not None else file_name)
        try:
            _WORKING_COPY_PATH.validate_python(path.description)
        except ValidationError as exc:
            msg = f'path: {exc.errors(include_input=False)[0]["msg"]}'
            raise ConfigurationBoxValidationException(msg) from None
        return path

    @classmethod
    def from_description(cls, path: str) -> Self:
        return cls(path.removesuffix(DESCRIPTION_SUFFIX))

    @classmethod
    def from_sls(cls, path: str) -> Self:
        return cls(path.removesuffix(SLS_SUFFIX))

    @property
    def name(self) -> str:
        return self._stem.rsplit('/', 1)[-1]

    @property
    def state_name(self) -> str:
        return self._stem.removesuffix('/init').replace('/', '.')

    @property
    def description(self) -> str:
        return self._stem + DESCRIPTION_SUFFIX

    @property
    def sls(self) -> str:
        return self._stem + SLS_SUFFIX

    def check_state_conflict(self, other: Self) -> None:
        if self != other and self.state_name == other.state_name:
            raise StateNameConflictException(self.state_name, self.sls, other.sls)


def needs_sls(meta: dict[str, Any] | None) -> bool:
    return meta is not None and meta['fun'] == 'state.apply'


def build_tree(files: list[PathProjectionSchema]) -> list[TreeEntrySchema]:
    """Build the tree from files ordered by ascending path."""
    root: list[TreeEntrySchema] = []
    directories = {'': root}
    for file in files:
        parts = file.path.split('/')
        parent = ''
        for part in parts[:-1]:
            path = f'{parent}/{part}' if parent else part
            if path not in directories:
                directory = TreeEntrySchema(name=part, path=path, children=[])
                directories[parent].append(directory)
                if directory.children is not None:
                    directories[path] = directory.children
            parent = path
        directories[parent].append(TreeEntrySchema(name=parts[-1], path=file.path))
    return root


def serialize_manifest(title: str, description: str | None, previous: bytes | None = None) -> bytes:
    yaml = YAML(typ='safe')
    yaml.default_flow_style = False
    try:
        values = yaml.load(previous) if previous is not None else {}
    except (ReaderError, UnicodeError):
        msg = f'{MANIFEST}: invalid encoding'
        raise ConfigurationBoxStorageException(msg) from None
    except (YAMLError, ValueError):
        msg = f'{MANIFEST}: invalid YAML'
        raise ConfigurationBoxStorageException(msg) from None
    if not isinstance(values, dict):
        msg = f'{MANIFEST}: expected a mapping'
        raise ConfigurationBoxStorageException(msg)

    values.update(title=title, description=description)
    stream = BytesIO()
    try:
        yaml.dump(values, stream)
    except (YAMLError, UnicodeError):
        msg = f'{MANIFEST}: cannot serialize YAML'
        raise ConfigurationBoxStorageException(msg) from None
    return stream.getvalue()
