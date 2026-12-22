"""Span collector — mutable accumulator for execution spans."""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from weevr.errors import failure_reason
from weevr.telemetry.context import (
    Attribution,
    current_attribution,
    reset_attribution,
    set_attribution,
)
from weevr.telemetry.span import (
    ExecutionSpan,
    SpanEvent,
    SpanLink,
    SpanStatus,
    generate_span_id,
)

if TYPE_CHECKING:
    from weevr.diagnostics import Diagnostic
    from weevr.telemetry.checks import CheckResult
    from weevr.telemetry.dispatch import SinkDispatcher
    from weevr.telemetry.payloads import HookResult

NODE_SPAN_PREFIXES = ("loom:", "weave:", "thread:")
"""Name prefixes of node spans; every other span is an action span."""


def is_node_span(name: str) -> bool:
    """Whether a span name names a loom, weave or thread span."""
    return name.startswith(NODE_SPAN_PREFIXES)


class SpanBuilder:
    """Mutable builder for constructing an ExecutionSpan incrementally.

    Created by :meth:`SpanCollector.start_span`. Accumulate attributes and
    events during execution, then call :meth:`finish` to produce an immutable
    :class:`ExecutionSpan`.
    """

    def __init__(self, trace_id: str, span_id: str, name: str, parent_span_id: str | None) -> None:
        """Initialize a span builder with identity and parent linkage."""
        self._trace_id = trace_id
        self._span_id = span_id
        self._name = name
        self._parent_span_id = parent_span_id
        self._start_time = datetime.now(UTC)
        self._attributes: dict[str, str | int | float | bool] = {}
        self._events: list[SpanEvent] = []
        self._links: list[SpanLink] = []
        self._finished = False

    @property
    def span_id(self) -> str:
        """The pre-assigned span ID for this builder."""
        return self._span_id

    @property
    def trace_id(self) -> str:
        """The trace ID this span belongs to."""
        return self._trace_id

    @property
    def name(self) -> str:
        """The span's name."""
        return self._name

    @property
    def parent_span_id(self) -> str | None:
        """The span id of the parent span; ``None`` for a root span."""
        return self._parent_span_id

    def set_attribute(self, key: str, value: str | int | float | bool) -> None:
        """Set a key-value attribute on the span."""
        self._attributes[key] = value

    def add_event(
        self, name: str, attributes: dict[str, str | int | float | bool] | None = None
    ) -> None:
        """Add a timestamped event to the span."""
        self._events.append(
            SpanEvent(
                name=name,
                timestamp=datetime.now(UTC),
                attributes=attributes or {},
            )
        )

    def add_link(
        self, span_id: str, attributes: dict[str, str | int | float | bool] | None = None
    ) -> None:
        """Link this span to another span of the same trace.

        Args:
            span_id: The span id of the linked span.
            attributes: What the link means (for example ``weevr.link.kind``).
        """
        self._links.append(
            SpanLink(trace_id=self._trace_id, span_id=span_id, attributes=attributes or {})
        )

    def finish(
        self, status: SpanStatus = SpanStatus.OK, status_message: str | None = None
    ) -> ExecutionSpan:
        """Finalize the span and return an immutable ExecutionSpan.

        Args:
            status: Final status of the span.
            status_message: Description of the failure for an ERROR status.

        Returns:
            Immutable ExecutionSpan with all accumulated attributes and events.

        Raises:
            RuntimeError: If finish() has already been called on this builder.
        """
        if self._finished:
            raise RuntimeError(f"Span '{self._name}' ({self._span_id}) already finished")
        self._finished = True
        return ExecutionSpan(
            trace_id=self._trace_id,
            span_id=self._span_id,
            parent_span_id=self._parent_span_id,
            name=self._name,
            status=status,
            start_time=self._start_time,
            end_time=datetime.now(UTC),
            attributes=self._attributes,
            events=self._events,
            links=self._links,
            status_message=status_message,
        )


class SpanCollector:
    """Mutable collector that accumulates finished spans during execution.

    Each execution scope (thread, weave, loom) gets its own collector.
    Thread-level collectors are merged into the weave-level collector after
    thread completion, ensuring no contention during concurrent execution.

    With a ``dispatch``, the collector reports each action span (any span
    not named ``loom:``, ``weave:`` or ``thread:``) to it when the span
    starts and when it is added finished; spans arriving by :meth:`merge`
    were reported by the collector that recorded them.
    """

    def __init__(
        self,
        trace_id: str,
        run_attributes: Mapping[str, str | int | float | bool] | None = None,
        dispatch: SinkDispatcher | None = None,
    ) -> None:
        """Initialize a collector bound to a trace ID.

        Args:
            trace_id: The trace every span of this collector belongs to.
            run_attributes: Attributes describing the whole run (for example
                ``weevr.source_kind``), set on every root span this collector
                starts — a span with no parent.
            dispatch: The run's sink dispatcher; ``None`` streams nothing.
        """
        self._trace_id = trace_id
        self._dispatch = dispatch
        self._run_attributes = dict(run_attributes or {})
        self._spans: list[ExecutionSpan] = []
        self._diagnostics: dict[str | None, list[Diagnostic]] = {}
        self._hook_results: dict[str | None, list[HookResult]] = {}
        self._children_index: tuple[int, dict[str, list[ExecutionSpan]]] | None = None

    @property
    def trace_id(self) -> str:
        """The trace ID this collector is bound to."""
        return self._trace_id

    @property
    def dispatch(self) -> SinkDispatcher | None:
        """The run's sink dispatcher; ``None`` when the run streams no records."""
        return self._dispatch

    def start_span(self, name: str, parent_span_id: str | None = None) -> SpanBuilder:
        """Start building a new span.

        Args:
            name: Human-readable span name (e.g., "thread:customer_dim").
            parent_span_id: Optional parent span ID for hierarchy.

        Returns:
            A mutable SpanBuilder to accumulate attributes and events.
        """
        builder = SpanBuilder(
            trace_id=self._trace_id,
            span_id=generate_span_id(),
            name=name,
            parent_span_id=parent_span_id,
        )
        if parent_span_id is None:
            for key, value in self._run_attributes.items():
                builder.set_attribute(key, value)
        if self._dispatch is not None and not is_node_span(name):
            self._dispatch.action_started(builder)
        return builder

    def add_span(self, span: ExecutionSpan) -> None:
        """Add a finished span to the collector."""
        self._spans.append(span)
        if self._dispatch is not None and not is_node_span(span.name):
            self._dispatch.action_completed(span)

    def merge(self, other: SpanCollector) -> None:
        """Merge spans, diagnostics and hook results from another collector into this one.

        Used to combine thread-level collectors into the weave-level collector
        after thread completion.
        """
        self._spans.extend(other._spans)
        for span_id, found in other._diagnostics.items():
            self._diagnostics.setdefault(span_id, []).extend(found)
        for span_id, results in other._hook_results.items():
            self._hook_results.setdefault(span_id, []).extend(results)

    def add_diagnostic(self, span_id: str | None, found: Diagnostic) -> None:
        """Keep a diagnostic for the node whose span is ``span_id``.

        Read when a thread fails: its node is built from its collector alone,
        so this is how what it reported before the failure reaches it. A loom
        or weave that raises builds no node.
        """
        self._diagnostics.setdefault(span_id, []).append(found)

    def diagnostics(self, span_id: str | None) -> list[Diagnostic]:
        """The diagnostics kept for the node whose span is ``span_id``, in order."""
        return list(self._diagnostics.get(span_id, ()))

    def add_hook_result(self, span_id: str | None, result: HookResult) -> None:
        """Keep a hook step's result for the node whose span is ``span_id``.

        Read when a thread fails, as :meth:`add_diagnostic` is.
        """
        self._hook_results.setdefault(span_id, []).append(result)

    def hook_results(self, span_id: str | None) -> list[HookResult]:
        """The hook results kept for the node whose span is ``span_id``, in order."""
        return list(self._hook_results.get(span_id, ()))

    def record_check(self, parent_span_id: str | None, check: CheckResult) -> None:
        """Pass a check evaluated under ``parent_span_id`` to the run's sink dispatcher.

        Nothing is kept here: without a dispatcher the check goes nowhere.
        """
        if self._dispatch is not None:
            self._dispatch.check_evaluated(parent_span_id, check)

    def get_spans(self) -> list[ExecutionSpan]:
        """Return all collected spans."""
        return list(self._spans)

    def _by_parent(self) -> dict[str, list[ExecutionSpan]]:
        """Return the spans grouped by parent span id, rebuilt only when spans were added.

        Spans are only ever appended (``add_span``, ``merge``), so the span count
        identifies the collector state the index was built for.
        """
        cached = self._children_index
        if cached is not None and cached[0] == len(self._spans):
            return cached[1]
        by_parent: dict[str, list[ExecutionSpan]] = {}
        for span in self._spans:
            if span.parent_span_id is not None:
                by_parent.setdefault(span.parent_span_id, []).append(span)
        self._children_index = (len(self._spans), by_parent)
        return by_parent

    def descendants(
        self, span_id: str, exclude: Collection[str] = frozenset()
    ) -> list[ExecutionSpan]:
        """Return the spans recorded under *span_id*, in collection order.

        Walks parent links transitively. A span whose id is in *exclude* is
        left out together with everything under it — used to leave another
        tree node's span (a weave's threads) to that node.

        Args:
            span_id: The span whose descendants to return.
            exclude: Span ids to leave out, subtree included.

        Returns:
            Every collected span with *span_id* as an ancestor, except the
            excluded subtrees.
        """
        by_parent = self._by_parent()
        found: set[str] = set()
        pending = [span_id]
        while pending:
            for child in by_parent.get(pending.pop(), []):
                if child.span_id in exclude or child.span_id in found:
                    continue
                found.add(child.span_id)
                pending.append(child.span_id)
        return [s for s in self._spans if s.span_id in found]


@contextmanager
def action_span(
    collector: SpanCollector | None,
    name: str,
    parent_span_id: str | None,
    attributes: Mapping[str, str | int | float | bool] | None = None,
) -> Iterator[SpanBuilder | None]:
    """Record the body as a child span of *parent_span_id*, finished on exit.

    Used around the places Spark executes work (a source read, a write, an
    export). The span finishes OK when the body returns. When it raises, the
    span finishes ERROR with the error as ``status_message`` and an ``error``
    event, and the exception propagates. Attributes are tier 1 only — names,
    enums and counts, never paths, expressions or error text.

    Only ``Exception`` is caught: an interrupt (``KeyboardInterrupt``,
    ``SystemExit``) leaves the span unfinished, as the thread span does.

    While the body runs, the span is the active span of the attribution
    (:mod:`weevr.telemetry.context`); the previous one is put back on exit.

    Args:
        collector: The collector the span goes to; ``None`` records nothing.
        name: Span name, for example ``"read:orders"``.
        parent_span_id: The span the action runs under.
        attributes: Attributes known before the action runs.

    Yields:
        The span's builder, to add attributes known only after the action;
        ``None`` without a collector.
    """
    if collector is None:
        yield None
        return
    builder = collector.start_span(name, parent_span_id=parent_span_id)
    for key, value in (attributes or {}).items():
        builder.set_attribute(key, value)
    token = set_attribution((current_attribution() or Attribution()).for_span(builder.span_id))
    try:
        yield builder
    except Exception as exc:
        message = failure_reason(exc)
        builder.add_event("error", {"weevr.event.message": message})
        collector.add_span(builder.finish(SpanStatus.ERROR, message))
        raise
    else:
        collector.add_span(builder.finish())
    finally:
        reset_attribution(token)
