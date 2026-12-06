"""Foundation Platform Python SDK

A Python SDK for interacting with the Foundation Platform API.
"""

from ._api_key import resolve_api_key
from .enums import LossFileType, LossType
from .exceptions import (
    AmbiguousNameError,
    AuthenticationError,
    ConflictError,
    ExportError,
    FoundationError,
    FoundationHTTPError,
    LossGroupAttachError,
    LossSetValidationError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    ReadOnlyVersionError,
    RollupError,
    ServerError,
    ValidationError,
)
from .models import (
    FieldAdjustment,
    FoundationClient,
    Layer,
    LayeredLosses,
    LossAdjustment,
    LossGroup,
    LossGroupUploadResult,
    LossScale,
    LossSetResult,
    MetricResults,
    ModuleCustomTable,
    NamedCollection,
    Portfolio,
    PortfolioLayeredLosses,
    Program,
    ProgramVersion,
    ProgramVersions,
    ReferenceRun,
    ReferenceRunConfigurations,
    ReferenceRuns,
    ReferenceTable,
    RollupRun,
    Rows,
    RunConfiguration,
    RunConfigurations,
    Scenario,
    Template,
    Templates,
    UnavailableReferenceRun,
    Ylt,
)

__version__ = "0.18.0"
__all__ = [
    "AmbiguousNameError",
    "AuthenticationError",
    "ConflictError",
    "ExportError",
    "FieldAdjustment",
    "FoundationClient",
    "FoundationError",
    "FoundationHTTPError",
    "Layer",
    "LayeredLosses",
    "LossAdjustment",
    "LossFileType",
    "LossGroup",
    "LossGroupAttachError",
    "LossGroupUploadResult",
    "LossScale",
    "LossSetResult",
    "LossSetValidationError",
    "LossType",
    "MetricResults",
    "ModuleCustomTable",
    "NamedCollection",
    "NotFoundError",
    "PermissionDeniedError",
    "Portfolio",
    "PortfolioLayeredLosses",
    "Program",
    "ProgramVersion",
    "ProgramVersions",
    "RateLimitError",
    "ReadOnlyVersionError",
    "ReferenceRun",
    "ReferenceRunConfigurations",
    "ReferenceRuns",
    "ReferenceTable",
    "RollupError",
    "RollupRun",
    "Rows",
    "RunConfiguration",
    "RunConfigurations",
    "Scenario",
    "ServerError",
    "Template",
    "Templates",
    "UnavailableReferenceRun",
    "ValidationError",
    "Ylt",
    "get_client",
]


def get_client(
    *,
    base_url: str,
    api_key: str | None = None,
    timeout: float | None = FoundationClient.DEFAULT_TIMEOUT,
) -> FoundationClient:
    """
    Create and authenticate a Foundation Platform client.

    Args:
        base_url: Base URL for the API (e.g., "https://your-instance.foundationplatform.com")
        api_key: API key, created in Admin UI at General > API Keys. Omit it to
            read the FOUNDATION_API_KEY environment variable.
        timeout: Per-socket timeout in seconds for every request; None waits forever

    Returns:
        Authenticated FoundationClient instance

    Example:
        >>> import foundation
        >>> client = foundation.get_client(
        ...     base_url="https://your-instance.foundationplatform.com"
        ... )
        >>> program = client.get_program(2455)
        >>> print(program.name)
    """
    # Rebound, so this frame shows the masked form in a traceback printed with its
    # locals, as authenticate() does for its own.
    api_key = resolve_api_key(api_key)
    client = FoundationClient(base_url=base_url, timeout=timeout)
    client.authenticate(api_key)
    return client
