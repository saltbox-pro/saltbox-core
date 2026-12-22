from fastapi import status

from saltbox_core.exceptions import CoreException


class ConfigurationBoxException(CoreException):
    detail = 'Configuration source error'


class SourceNotFoundException(ConfigurationBoxException):
    status_code = status.HTTP_404_NOT_FOUND
    detail = 'source_id: source not found'


class FileNotFoundException(ConfigurationBoxException):
    status_code = status.HTTP_404_NOT_FOUND
    detail = 'File not found'

    def __init__(self, path: str) -> None:
        super().__init__(f'{self.detail}: {path}')


class TemplateNotFoundException(ConfigurationBoxException):
    status_code = status.HTTP_404_NOT_FOUND
    detail = 'template_id: template not found'


class FilePathConflictException(ConfigurationBoxException):
    status_code = status.HTTP_409_CONFLICT
    detail = 'Path conflicts with an existing file or directory'

    def __init__(self, path: str) -> None:
        super().__init__(f'{self.detail}: {path}')


class SourceVersionMismatchException(ConfigurationBoxException):
    status_code = status.HTTP_412_PRECONDITION_FAILED
    detail = 'If-Match: working copy version has changed'


class ConfigurationBoxValidationException(ConfigurationBoxException):
    status_code = status.HTTP_422_UNPROCESSABLE_ENTITY
    detail = 'Invalid working copy data'


class ConfigurationBoxStorageException(ConfigurationBoxException):
    status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    detail = 'Storage unavailable'
