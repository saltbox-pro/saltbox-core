from fastapi import status

from saltbox_core.exceptions import CoreException


class MasterServiceException(CoreException):
    """Base exception for MasterService."""

    detail: str = 'MasterService error occurred'


class UnknownUserException(MasterServiceException):
    """Exception raised when an unknown user is specified."""

    status_code: int = status.HTTP_400_BAD_REQUEST
    detail: str = 'Unknown user specified'


class TimeoutResponseToMasterException(MasterServiceException):
    """Exception raised when a timeout occurs while waiting for a response from a master."""

    status_code: int = status.HTTP_504_GATEWAY_TIMEOUT
    detail: str = 'Execution is too long, try lesser count of load size or wait master to boot'


class ConfigurationConflictException(MasterServiceException):
    status_code = status.HTTP_409_CONFLICT
    detail = 'Configuration editor is busy or the session has expired.'


class InvalidConfigurationException(MasterServiceException):
    status_code = status.HTTP_422_UNPROCESSABLE_ENTITY
    detail = 'Invalid configuration.'


class ConfigurationExchangeException(MasterServiceException):
    status_code = status.HTTP_502_BAD_GATEWAY
    detail = 'Invalid response from controller.'
