"""Tests for SpanCollector and SpanBuilder."""

import pytest

from weevr.diagnostics import diagnostic
from weevr.telemetry.collector import SpanBuilder, SpanCollector
from weevr.telemetry.payloads import HookResult
from weevr.telemetry.span import SpanStatus, generate_trace_id


def _raise(exc: BaseException) -> None:
    """Raise ``exc`` from a call, so the raise is not a bare statement in the test body."""
    raise exc


class TestSpanBuilder:
    def test_finish_produces_span(self) -> None:
        builder = SpanBuilder(trace_id="a" * 32, span_id="b" * 16, name="test", parent_span_id=None)
        span = builder.finish(SpanStatus.OK)
        assert span.trace_id == "a" * 32
        assert span.span_id == "b" * 16
        assert span.name == "test"
        assert span.status == SpanStatus.OK
        assert span.end_time is not None
        assert span.parent_span_id is None

    def test_links_and_status_message(self) -> None:
        builder = SpanCollector("a" * 32).start_span("x")
        builder.add_link("b" * 16, {"weevr.link.kind": "upstream"})
        span = builder.finish(SpanStatus.ERROR, status_message="boom")
        assert span.status_message == "boom"
        assert span.links[0].span_id == "b" * 16
        assert span.links[0].trace_id == "a" * 32
        assert span.links[0].attributes == {"weevr.link.kind": "upstream"}

    def test_set_attribute(self) -> None:
        builder = SpanBuilder(trace_id="a" * 32, span_id="b" * 16, name="test", parent_span_id=None)
        builder.set_attribute("rows_read", 100)
        builder.set_attribute("duration_ms", 42)
        span = builder.finish()
        assert span.attributes["rows_read"] == 100
        assert span.attributes["duration_ms"] == 42

    def test_add_event(self) -> None:
        builder = SpanBuilder(trace_id="a" * 32, span_id="b" * 16, name="test", parent_span_id=None)
        builder.add_event("validation_start", {"rules": 3})
        builder.add_event("validation_end")
        span = builder.finish()
        assert len(span.events) == 2
        assert span.events[0].name == "validation_start"
        assert span.events[0].attributes == {"rules": 3}
        assert span.events[1].name == "validation_end"

    def test_finish_twice_raises(self) -> None:
        builder = SpanBuilder(trace_id="a" * 32, span_id="b" * 16, name="test", parent_span_id=None)
        builder.finish()
        with pytest.raises(RuntimeError, match="already finished"):
            builder.finish()

    def test_parent_span_id(self) -> None:
        builder = SpanBuilder(
            trace_id="a" * 32, span_id="b" * 16, name="child", parent_span_id="c" * 16
        )
        span = builder.finish()
        assert span.parent_span_id == "c" * 16

    def test_span_id_property(self) -> None:
        builder = SpanBuilder(trace_id="a" * 32, span_id="b" * 16, name="test", parent_span_id=None)
        assert builder.span_id == "b" * 16


class TestSpanCollector:
    def test_start_and_finish_span(self) -> None:
        tid = generate_trace_id()
        collector = SpanCollector(tid)
        builder = collector.start_span("thread:customer")
        builder.set_attribute("rows", 50)
        span = builder.finish(SpanStatus.OK)
        collector.add_span(span)

        spans = collector.get_spans()
        assert len(spans) == 1
        assert spans[0].name == "thread:customer"
        assert spans[0].trace_id == tid
        assert spans[0].attributes["rows"] == 50

    def test_multiple_spans(self) -> None:
        tid = generate_trace_id()
        collector = SpanCollector(tid)
        for i in range(3):
            builder = collector.start_span(f"thread:{i}")
            span = builder.finish()
            collector.add_span(span)

        assert len(collector.get_spans()) == 3

    def test_merge_collectors(self) -> None:
        tid = generate_trace_id()
        c1 = SpanCollector(tid)
        c2 = SpanCollector(tid)

        b1 = c1.start_span("thread:a")
        c1.add_span(b1.finish())
        b2 = c2.start_span("thread:b")
        c2.add_span(b2.finish())

        c1.merge(c2)
        spans = c1.get_spans()
        assert len(spans) == 2
        names = {s.name for s in spans}
        assert names == {"thread:a", "thread:b"}

    def test_isolation(self) -> None:
        """Two collectors with the same trace_id don't interfere."""
        tid = generate_trace_id()
        c1 = SpanCollector(tid)
        c2 = SpanCollector(tid)

        b1 = c1.start_span("span_a")
        c1.add_span(b1.finish())

        assert len(c1.get_spans()) == 1
        assert len(c2.get_spans()) == 0

    def test_get_spans_returns_copy(self) -> None:
        tid = generate_trace_id()
        collector = SpanCollector(tid)
        builder = collector.start_span("test")
        collector.add_span(builder.finish())

        spans = collector.get_spans()
        spans.clear()
        assert len(collector.get_spans()) == 1

    def test_trace_id_property(self) -> None:
        tid = generate_trace_id()
        collector = SpanCollector(tid)
        assert collector.trace_id == tid

    def test_start_span_with_parent(self) -> None:
        tid = generate_trace_id()
        collector = SpanCollector(tid)
        parent_builder = collector.start_span("weave:dim")
        parent_span = parent_builder.finish()
        collector.add_span(parent_span)

        child_builder = collector.start_span("thread:customer", parent_span_id=parent_span.span_id)
        child_span = child_builder.finish()
        collector.add_span(child_span)

        spans = collector.get_spans()
        assert spans[1].parent_span_id == spans[0].span_id


class TestDescendants:
    def _tree(self) -> tuple[SpanCollector, dict[str, str]]:
        collector = SpanCollector(generate_trace_id())
        ids: dict[str, str] = {}

        def add(name: str, parent: str | None) -> None:
            builder = collector.start_span(name, ids.get(parent) if parent else None)
            ids[name] = builder.span_id
            collector.add_span(builder.finish())

        add("weave", None)
        add("hook", "weave")
        add("thread", "weave")
        add("cte", "thread")
        add("other_root", None)
        add("nested", "hook")
        return collector, ids

    def test_returns_transitive_children_in_collection_order(self) -> None:
        collector, ids = self._tree()
        names = [s.name for s in collector.descendants(ids["weave"])]
        assert names == ["hook", "thread", "cte", "nested"]

    def test_excluded_subtrees_are_left_out(self) -> None:
        collector, ids = self._tree()
        names = [s.name for s in collector.descendants(ids["weave"], exclude={ids["thread"]})]
        assert names == ["hook", "nested"]

    def test_unknown_span_has_no_descendants(self) -> None:
        collector, _ = self._tree()
        assert collector.descendants("f" * 16) == []

    def test_spans_added_after_a_lookup_are_seen(self) -> None:
        collector, ids = self._tree()
        assert [s.name for s in collector.descendants(ids["cte"])] == []
        late = collector.start_span("late", ids["cte"])
        collector.add_span(late.finish())
        assert [s.name for s in collector.descendants(ids["cte"])] == ["late"]

    def test_spans_merged_after_a_lookup_are_seen(self) -> None:
        collector, ids = self._tree()
        assert [s.name for s in collector.descendants(ids["thread"])] == ["cte"]
        other = SpanCollector(collector.trace_id)
        merged = other.start_span("merged", ids["thread"])
        other.add_span(merged.finish())
        collector.merge(other)
        assert [s.name for s in collector.descendants(ids["thread"])] == ["cte", "merged"]


class TestActionSpan:
    def test_records_an_ok_child_span_with_attributes(self) -> None:
        from weevr.telemetry.collector import action_span

        collector = SpanCollector(generate_trace_id())
        parent = collector.start_span("thread:t")
        with action_span(collector, "write", parent.span_id, {"weevr.write.mode": "append"}) as s:
            assert s is not None
            s.set_attribute("weevr.rows.written", 3)
        [span] = collector.get_spans()
        assert span.name == "write"
        assert span.parent_span_id == parent.span_id
        assert span.status == SpanStatus.OK
        assert span.status_message is None
        assert span.attributes == {"weevr.write.mode": "append", "weevr.rows.written": 3}

    def test_failure_finishes_error_with_message_and_reraises(self) -> None:
        from weevr.telemetry.collector import action_span

        collector = SpanCollector(generate_trace_id())
        with (
            pytest.raises(ValueError, match="bad input"),
            action_span(collector, "cte:x", "b" * 16),
        ):
            _raise(ValueError("bad input"))
        [span] = collector.get_spans()
        assert span.status == SpanStatus.ERROR
        assert span.status_message == "bad input"
        assert [e.name for e in span.events] == ["error"]

    def test_message_falls_back_to_the_error_type(self) -> None:
        from weevr.telemetry.collector import action_span

        collector = SpanCollector(generate_trace_id())
        with pytest.raises(KeyError), action_span(collector, "read:x", "b" * 16):
            _raise(KeyError())
        assert collector.get_spans()[0].status_message == "KeyError"

    def test_no_collector_yields_none_and_records_nothing(self) -> None:
        from weevr.telemetry.collector import action_span

        with action_span(None, "write", None) as s:
            assert s is None


def test_merge_carries_diagnostics() -> None:
    thread, weave = SpanCollector("t" * 32), SpanCollector("t" * 32)
    found = diagnostic("Q101", "gate failed")
    thread.add_diagnostic("s1", found)
    weave.merge(thread)
    assert weave.diagnostics("s1") == [found]


def test_merge_carries_hook_results() -> None:
    thread, weave = SpanCollector("t" * 32), SpanCollector("t" * 32)
    ran = HookResult(step_type="log_message", phase="pre")
    thread.add_hook_result("s1", ran)
    weave.merge(thread)
    assert weave.hook_results("s1") == [ran]
    assert weave.hook_results("s2") == []
