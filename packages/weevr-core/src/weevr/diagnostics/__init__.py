"""Coded diagnostics: one record shape and one code registry for every problem weevr reports.

Match on :attr:`Diagnostic.code`, never on message text. The published code
list is generated from :data:`REGISTRY`.
"""

from weevr.diagnostics.record import Category, Diagnostic, Severity
from weevr.diagnostics.registry import (
    DOCS_BASE_URL,
    REGISTRY,
    RETIRED_CODES,
    RegistryEntry,
    Stability,
    diagnostic,
    track_usage,
)
from weevr.diagnostics.rules import rule_error
from weevr.library_logging import attach_null_handler

# The core's logging posture: nearly every core entry path imports this package.
attach_null_handler()

__all__ = [
    "DOCS_BASE_URL",
    "REGISTRY",
    "RETIRED_CODES",
    "Category",
    "Diagnostic",
    "RegistryEntry",
    "Severity",
    "Stability",
    "diagnostic",
    "rule_error",
    "track_usage",
]
