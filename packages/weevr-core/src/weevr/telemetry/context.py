"""Where am I: the run, node and step the running code belongs to, on every log record.

The engine keeps one :class:`Attribution` in a :class:`~contextvars.ContextVar`:
the run's id and trace id, the loom, weave and thread running, the node's
tree path (``daily/sales/orders``, the same path records carry as
``weevr.node.path``), the active span and, inside a pipeline step, the step's
index and type. Each node sets its part when its span opens: the run in
``Context.run``, the loom, weave and thread in their runners, an action in
its span, a step while it is applied.

A ContextVar is per Python thread, and a thread pool does not copy the
submitter's context into its workers. A weave therefore hands its
attribution to each thread it submits, and the thread sets its own from it.
Every function that sets the attribution is wrapped in
:func:`restores_attribution`, which puts back what was there when the call
returns or raises, so a pool worker reused for another thread starts empty.

Step attribution says where a step was planned: Spark plans lazily, so a log
line Spark itself causes while it later executes the plan (inside the write)
carries the action's span, not the step.

Stdlib records: an :class:`AttributionFilter` stamps the fields named in
:data:`LOG_FIELDS` on each weevr record (``None`` when unknown), the names
the record mirror already uses for its ``extra``. A value already on the
record — the mirror's own ``span_id`` or ``node_path`` — is kept. One shared
filter sits in two places (:func:`install_attribution_filter`, called
whenever the attribution is set and when a run starts):

- on ``weevr`` and on each ``weevr.*`` logger, once each. A filter added to
  a logger only sees records logged on that logger, not those propagating
  from its children, so each logger gets it. These filters stamp first,
  before any handler sees the record. The loggers are rescanned only when
  the logging registry has grown since the last scan;
- on the ``weevr`` logger's library handler
  (:func:`weevr.library_logging.library_handler`, a ``NullHandler`` that runs
  its filters), as a backstop for a ``weevr.*`` logger created between two
  scans (a module imported lazily mid-run): its records are stamped when
  they reach ``weevr``'s handlers, before the root logger's handlers see them.

Limits, until the next scan picks such a logger up: its records are not
stamped for a handler on the logger itself or on a logger between it and
``weevr`` (the library handler runs after those), nor at all when such a
logger does not propagate. The scan is skipped while the registry's size is
unchanged, so a logger that takes the place of a placeholder (``weevr.a``
created after ``weevr.a.b``) waits for the registry to grow again; the
library handler still stamps its records. weevr adds no handler beyond its one
``NullHandler`` and sets no level; it leaves the root logger, other
libraries' loggers and the global record factory alone.
"""

from __future__ import annotations

import functools
import logging
import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass, replace
from typing import Any, Literal, ParamSpec, TypeVar

from weevr.library_logging import LIBRARY_LOGGER, attach_null_handler, library_handler

# This module touches the weevr logger but imports nothing that brings in weevr.diagnostics.
attach_null_handler()

type NodeKind = Literal["loom", "weave", "thread"]

LOG_FIELDS: tuple[str, ...] = (
    "run_id",
    "trace_id",
    "span_id",
    "node_path",
    "loom_name",
    "weave_name",
    "thread_name",
    "step_index",
    "step_type",
)
"""The attributes stamped on every weevr ``LogRecord``, in order."""


@dataclass(frozen=True, slots=True)
class Attribution:
    """The run, node and step running code belongs to.

    Attributes:
        run_id: The run's id; today the run's trace id.
        trace_id: The run's trace id.
        span_id: The active span: the node's, or the action's inside one.
        loom: The running loom's name.
        weave: The running weave's name.
        thread: The running thread's name.
        node_path: The node's tree path, its ancestors' names joined by
            ``/`` (``weevr.node.path`` on records).
        step_index: Zero-based index of the pipeline step being planned.
        step_type: That step's type key (``filter``, ``derive``).
    """

    run_id: str | None = None
    trace_id: str | None = None
    span_id: str | None = None
    loom: str | None = None
    weave: str | None = None
    thread: str | None = None
    node_path: str | None = None
    step_index: int | None = None
    step_type: str | None = None

    def for_node(
        self,
        kind: NodeKind,
        name: str,
        *,
        span_id: str | None = None,
        trace_id: str | None = None,
    ) -> Attribution:
        """The attribution of a node running under this one.

        Args:
            kind: ``loom``, ``weave`` or ``thread``.
            name: The node's config name.
            span_id: The node's span id; ``None`` when spans are not collected.
            trace_id: The node's trace id; ``None`` keeps this one's. A root
                node with no run id takes it as its run id.

        Returns:
            A copy naming the node, its path under this one's (a loom's is
            its name), and no step; a loom drops the weave and thread, a
            weave the thread.
        """
        trace = trace_id if trace_id is not None else self.trace_id
        # A loom is always the run's root.
        path = f"{self.node_path}/{name}" if self.node_path and kind != "loom" else name
        names = {
            "loom": (name, None, None),
            "weave": (self.loom, name, None),
            "thread": (self.loom, self.weave, name),
        }[kind]
        return Attribution(
            run_id=self.run_id if self.run_id is not None else trace,
            trace_id=trace,
            span_id=span_id,
            loom=names[0],
            weave=names[1],
            thread=names[2],
            node_path=path,
        )

    def for_span(self, span_id: str) -> Attribution:
        """A copy whose active span is ``span_id`` (an action under this node)."""
        return replace(self, span_id=span_id)

    def for_step(self, index: int, step_type: str) -> Attribution:
        """A copy naming the pipeline step being planned."""
        return replace(self, step_index=index, step_type=step_type)

    def record_attributes(self) -> dict[str, Any]:
        """The record attributes this attribution gives, under their published names.

        Returns:
            ``weevr.node.path``, ``weevr.step.index`` and ``weevr.step.type``,
            each only when known.
        """
        found = {
            "weevr.node.path": self.node_path,
            "weevr.step.index": self.step_index,
            "weevr.step.type": self.step_type,
        }
        return {name: value for name, value in found.items() if value is not None}

    def log_fields(self) -> dict[str, Any]:
        """The :data:`LOG_FIELDS` values a ``LogRecord`` gets from this attribution."""
        return {
            "run_id": self.run_id,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "node_path": self.node_path,
            "loom_name": self.loom,
            "weave_name": self.weave,
            "thread_name": self.thread,
            "step_index": self.step_index,
            "step_type": self.step_type,
        }


_EMPTY = Attribution()

_current: ContextVar[Attribution | None] = ContextVar("weevr_attribution", default=None)


def current_attribution() -> Attribution | None:
    """The attribution of the running code; ``None`` outside any run."""
    return _current.get()


def set_attribution(attribution: Attribution | None) -> Token[Attribution | None]:
    """Make ``attribution`` current, and make sure every weevr logger stamps it.

    Args:
        attribution: The new attribution; ``None`` clears it.

    Returns:
        The token :func:`reset_attribution` takes to put back the previous one.
    """
    install_attribution_filter()
    return _current.set(attribution)


def reset_attribution(token: Token[Attribution | None]) -> None:
    """Put back the attribution current before the :func:`set_attribution` that gave ``token``.

    Every later :func:`set_attribution` is undone too.
    """
    _current.reset(token)


@contextmanager
def attribution_scope(
    attribution: Attribution | None,
) -> Generator[Attribution | None, None, None]:
    """Make ``attribution`` current for the body, then put back the previous one.

    Args:
        attribution: The body's attribution.

    Yields:
        ``attribution``.
    """
    token = set_attribution(attribution)
    try:
        yield attribution
    finally:
        reset_attribution(token)


_P = ParamSpec("_P")
_R = TypeVar("_R")


# Module-level type variables: CodeQL misreads PEP 695 function type parameters.
def restores_attribution(function: Callable[_P, _R]) -> Callable[_P, _R]:  # noqa: UP047
    """Wrap ``function`` so the attribution is put back however the call ends.

    The wrapped function may set the attribution as it goes (when its span
    opens) without resetting it itself.
    """

    @functools.wraps(function)
    def restoring(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        """Call ``function``; reset the attribution in a ``finally``."""
        token = _current.set(_current.get())
        try:
            return function(*args, **kwargs)
        finally:
            _current.reset(token)

    return restoring


class AttributionFilter(logging.Filter):
    """Stamps the current attribution on each record its logger logs; never drops one."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Set every :data:`LOG_FIELDS` attribute the record lacks; keep the record."""
        attribution = _current.get() or _EMPTY
        for name, value in attribution.log_fields().items():
            if name not in record.__dict__:
                setattr(record, name, value)
        return True


_FILTER = AttributionFilter()


def _is_weevr_logger(name: str) -> bool:
    """Whether ``name`` is the ``weevr`` logger or one under it."""
    return name == LIBRARY_LOGGER or name.startswith(f"{LIBRARY_LOGGER}.")


_scan_lock = threading.Lock()


# Size of the logging registry at the last scan; -1 before the first.
class _Scan:
    """How many loggers the registry held when the filter was last installed."""

    size = -1


def install_attribution_filter() -> None:
    """Put the attribution filter on every weevr logger and on the library handler, once each.

    The loggers are rescanned only when the logging registry grew since the
    last call; a logger not yet created is picked up at the first call
    after it is, and stamped by the library handler until then. Nothing
    outside ``weevr`` is touched.
    """
    manager = logging.Logger.manager
    with _scan_lock:
        library_handler().addFilter(_FILTER)
        size = len(manager.loggerDict)
        if size == _Scan.size:
            return
        logging.getLogger(LIBRARY_LOGGER).addFilter(_FILTER)
        for name, found in list(manager.loggerDict.items()):
            if isinstance(found, logging.Logger) and _is_weevr_logger(name):
                found.addFilter(_FILTER)
        _Scan.size = size
