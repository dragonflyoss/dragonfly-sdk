"""dfget Python SDK: P2P-accelerated downloads for AI developers."""

from .client import (
    DEFAULT_ENDPOINT,
    DEFAULT_SOCKET_PATH,
    DfgetClient,
    DownloadProgress,
    DownloadResult,
    Entry,
    RepositoryResult,
)
from .errors import (
    DfgetError,
    DownloadError,
    InvalidArgumentError,
    OutputExistsError,
)

__version__ = "0.1.0"

__all__ = [
    "DfgetClient",
    "DownloadProgress",
    "DownloadResult",
    "RepositoryResult",
    "Entry",
    "DfgetError",
    "DownloadError",
    "InvalidArgumentError",
    "OutputExistsError",
    "DEFAULT_ENDPOINT",
    "DEFAULT_SOCKET_PATH",
    "__version__",
]
