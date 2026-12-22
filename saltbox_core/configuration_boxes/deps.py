from typing import Annotated

from fastapi import Depends, Header, Request

from saltbox_core.configuration_boxes.exceptions import ConfigurationBoxValidationException


def build_read_headers(version: int) -> dict[str, str]:
    return {'ETag': f'"{version}"', 'Cache-Control': 'no-store'}


def get_expected_version(request: Request, if_match: Annotated[str, Header()]) -> int:
    if len(request.headers.getlist('If-Match')) != 1:
        msg = 'If-Match: expected a single working copy version'
        raise ConfigurationBoxValidationException(msg)
    value = if_match[1:-1] if if_match.startswith('"') and if_match.endswith('"') else if_match
    if not value.isascii() or not value.isdecimal() or len(value) > 19 or int(value) >= 2**63:
        msg = 'If-Match: expected the working copy version'
        raise ConfigurationBoxValidationException(msg)
    return int(value)


def get_optional_version(request: Request, if_match: Annotated[str | None, Header()] = None) -> int | None:
    return get_expected_version(request, if_match) if if_match is not None else None


ExpectedVersion = Annotated[int, Depends(get_expected_version)]
OptionalVersion = Annotated[int | None, Depends(get_optional_version)]
