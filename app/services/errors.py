"""Error classification for retry vs permanent failure handling."""

from __future__ import annotations


class PermanentProcessingError(Exception):
    """Business/validation error that should not be retried."""


class TransientProcessingError(Exception):
    """Temporary infrastructure/processing error that may succeed on retry."""


def classify_error(exc: Exception) -> type[Exception]:
    if isinstance(exc, PermanentProcessingError):
        return PermanentProcessingError
    if isinstance(exc, TransientProcessingError):
        return TransientProcessingError
    # Unknown unexpected errors are treated as transient for POC retry demos
    return TransientProcessingError
