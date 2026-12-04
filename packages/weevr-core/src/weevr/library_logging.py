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
"""

from __future__ import annotations

import logging

LIBRARY_LOGGER = "weevr"
"""The logger every weevr logger sits under."""


def attach_null_handler() -> None:
    """Give the ``weevr`` logger one ``NullHandler``; a no-op when it has one."""
    weevr_logger = logging.getLogger(LIBRARY_LOGGER)
    if not any(isinstance(h, logging.NullHandler) for h in weevr_logger.handlers):
        weevr_logger.addHandler(logging.NullHandler())
