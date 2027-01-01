"""Exceptions raised by the dfget Python SDK."""

from __future__ import annotations


class DfgetError(Exception):
    """Base exception for all dfget SDK errors."""


class InvalidArgumentError(DfgetError, ValueError):
    """Raised when the arguments passed to the SDK are invalid."""


class OutputExistsError(DfgetError, FileExistsError):
    """Raised when the output file already exists and overwrite is disabled."""


class DownloadError(DfgetError):
    """Raised when dfdaemon fails to download a task.

    Attributes:
        code: gRPC status code name (e.g. ``"INTERNAL"``, ``"NOT_FOUND"``).
        details: Human readable error message returned by dfdaemon.
        backend_status_code: HTTP status code of the backend (source) response,
            if dfdaemon reported one through ``errordetails.v2.Backend``.
        backend_message: Error message reported by the backend, if any.
    """

    def __init__(
        self,
        details: str,
        *,
        code: str | None = None,
        backend_status_code: int | None = None,
        backend_message: str | None = None,
    ) -> None:
        super().__init__(details)
        self.code = code
        self.details = details
        self.backend_status_code = backend_status_code
        self.backend_message = backend_message

    def __str__(self) -> str:
        parts = []
        if self.code:
            parts.append(f"[{self.code}]")
        parts.append(self.details)
        if self.backend_status_code is not None:
            parts.append(f"(backend status code: {self.backend_status_code})")
        if self.backend_message:
            parts.append(f"(backend message: {self.backend_message})")
        return " ".join(parts)
