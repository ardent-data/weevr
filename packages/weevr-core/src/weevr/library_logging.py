"""weevr's logging posture as a library: a ``NullHandler`` on the ``weevr`` logger, nothing else.

weevr never adds handlers, sets levels or touches the root logger; a run's
output reaches users through its telemetry sinks, and an application's own
logging decides what it shows of the ``weevr.*`` loggers. The ``NullHandler``
keeps Python's last-resort handler from printing weevr's warnings to stderr
when the application configured no logging.

The ``weevr`` namespace has no ``__init__.py`` in a weevr-core-only install, so
the handler is attached from the core modules every entry path imports
(``weevr.diagnostics``, which the models, config loader, errors and telemetry
records all import) and from the engine's ``weevr/__init__.py``.

The handler is a ``NullHandler`` that runs its filters before discarding a
record (a plain ``NullHandler`` never runs them). weevr puts its attribution
filter there (:mod:`weevr.telemetry.context`), so a record of a ``weevr.*``
logger is stamped by the time it propagates past ``weevr``, even from a
logger too new to carry the filter itself. It still emits nothing, and has
no level and no formatter.
"""

from __future__ import annotations

import logging

LIBRARY_LOGGER = "weevr"
"""The logger every weevr logger sits under."""


_MARKER = "_weevr_library_handler"
"""Attribute set on weevr's handler; found by it, not by class, so a re-imported module finds it."""


class _LibraryNullHandler(logging.NullHandler):
    """A ``NullHandler`` that runs its filters, so they can stamp a record; emits nothing."""

    _weevr_library_handler = True

    def handle(self, record: logging.LogRecord) -> bool:
        """Run the filters on ``record`` and discard it.

        Returns:
            Whether the filters kept the record.
        """
        return bool(self.filter(record))


def library_handler() -> logging.Handler:
    """The handler weevr attaches to the ``weevr`` logger, attaching it first if needed."""
    attach_null_handler()
    return next(h for h in logging.getLogger(LIBRARY_LOGGER).handlers if _is_library_handler(h))


def _is_library_handler(handler: logging.Handler) -> bool:
    """Whether ``handler`` is weevr's own, attached by this module or an earlier import of it."""
    return getattr(handler, _MARKER, False) is True


def attach_null_handler() -> None:
    """Give the ``weevr`` logger its one ``NullHandler``; a no-op when it has it.

    A plain ``NullHandler`` already there (attached by an older import path)
    is replaced, so the logger still has exactly one. weevr's handler is found
    by a marker attribute, not its class, so re-importing this module (a
    notebook reload, a test clearing ``sys.modules``) never adds a second.
    """
    weevr_logger = logging.getLogger(LIBRARY_LOGGER)
    if any(_is_library_handler(h) for h in weevr_logger.handlers):
        return
    for handler in list(weevr_logger.handlers):
        if type(handler) is logging.NullHandler:
            weevr_logger.removeHandler(handler)
    weevr_logger.addHandler(_LibraryNullHandler())
