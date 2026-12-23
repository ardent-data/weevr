"""Check results: what each evaluated check says, and how it reaches the sinks that take it."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from documents import write_document, write_project
from weevr.context import Context
from weevr.telemetry.checks import CheckResult
from weevr.telemetry.collector import SpanCollector
from weevr.telemetry.dispatch import SinkDispatcher
from weevr.telemetry.payloads import GateResult, HookResult
from weevr.telemetry.redaction import Redactor
from weevr.telemetry.results import AssertionResult, AssertionStatus, ValidationResult
from weevr.telemetry.sink import CheckResultSink, TelemetrySink

TRACE = "c" * 32


class _PlainSink:
    """Records its calls by name; takes no checks."""

    def __init__(self, name: str = "plain", level: str = "minimal") -> None:
        self.name = name
        self.level = level
        self.calls: list[str] = []

    def open(self, run: Any) -> None:
        self.calls.append("open")

    def emit(self, record: Any) -> None:
        self.calls.append("emit")

    def close(self, summary: Any) -> None:
        self.calls.append("close")


class _CheckSink(_PlainSink):
    """Also takes checks; raises on each when ``broken``."""

    def __init__(self, name: str = "checks", *, broken: bool = False) -> None:
        super().__init__(name)
        self.broken = broken
        self.checks: list[CheckResult] = []

    def receive_check(self, check: CheckResult) -> None:
        self.checks.append(check)
        if self.broken:
            raise RuntimeError("no room")

    def seen(self) -> list[tuple[str | None, str | None, str]]:
        """Each check's node path, name (or type) and status, in arrival order."""
        return [(c.node_path, c.check_name or c.check_type, c.status) for c in self.checks]


# ---------------------------------------------------------------------------
# What each kind of check becomes
# ---------------------------------------------------------------------------


class TestFromValidation:
    @pytest.mark.parametrize(
        ("on_failure", "failed", "applied", "status", "blocking"),
        [
            ("abort", 1, True, "failed", True),
            ("abort", 0, True, "passed", True),
            ("abort", 0, False, "errored", True),
            ("quarantine", 1, True, "failed", False),
            ("quarantine", 0, False, "errored", True),
            ("warn", 1, True, "failed", False),
            ("warn", 0, False, "errored", False),
        ],
    )
    @pytest.mark.parametrize("severity", ["info", "warn", "error"])
    def test_status_and_blocking(
        self,
        on_failure: Any,
        severity: Any,
        failed: int,
        applied: bool,
        status: str,
        blocking: bool,
    ) -> None:
        check = CheckResult.from_validation(
            ValidationResult(
                rule_name="r",
                expression="v > 0",
                on_failure=on_failure,
                severity=severity,
                rows_passed=2,
                rows_failed=failed,
                applied=applied,
            )
        )
        assert (check.check_kind, check.check_name, check.expression) == (
            "validation",
            "r",
            "v > 0",
        )
        assert (check.status, check.blocking, check.severity) == (status, blocking, severity)
        assert (check.rows_passed, check.rows_failed) == ((2, failed) if applied else (None, None))


class TestFromAssertion:
    @pytest.mark.parametrize("status", list(AssertionStatus))
    def test_never_blocks(self, status: AssertionStatus) -> None:
        result = AssertionResult(
            assertion_type="unique", severity="error", status=status, details="d", columns=["id"]
        )
        check = CheckResult.from_assertion(result)
        assert (check.check_kind, check.check_type, check.check_name) == (
            "assertion",
            "unique",
            None,
        )
        assert (check.status, check.blocking) == (status.value, False)
        assert (check.check_columns, check.message) == (["id"], "d")


class TestFromGate:
    @pytest.mark.parametrize(("passed", "status"), [(True, "passed"), (False, "failed")])
    def test_evaluated(self, passed: bool, status: str) -> None:
        gate = GateResult(
            check="row_count", passed=passed, measured_value=3, threshold={"min_count": 5}
        )
        hook = HookResult(
            step_type="quality_gate", phase="post", severity="info", check="row_count"
        ).model_copy(update={"gate_result": gate})
        check = CheckResult.from_gate(hook, blocking=True)
        assert (check.check_type, check.phase, check.severity) == ("row_count", "post", "info")
        assert (check.status, check.blocking) == (status, True)
        assert (check.measured_value, check.threshold) == (3, {"min_count": 5})

    def test_a_check_that_raised(self) -> None:
        hook = HookResult(step_type="quality_gate", severity="warn", check="table_exists")
        check = CheckResult.from_gate(hook, blocking=False, reason="no catalog")
        assert (check.check_type, check.status, check.message) == (
            "table_exists",
            "errored",
            "no catalog",
        )


# ---------------------------------------------------------------------------
# Delivery
# ---------------------------------------------------------------------------


def _rule(expression: str = "v > 0") -> CheckResult:
    return CheckResult.from_validation(
        ValidationResult(
            rule_name="r",
            expression=expression,
            on_failure="warn",
            severity="warn",
            rows_passed=1,
            rows_failed=0,
        )
    )


def _collector(*sinks: Any, redact: bool = True) -> tuple[SpanCollector, SinkDispatcher, str]:
    """A collector streaming to ``sinks``, with a started thread node; and its span id."""
    dispatch = SinkDispatcher(list(sinks), redactor=Redactor(enabled=redact), trace_id=TRACE)
    collector = SpanCollector(TRACE, dispatch=dispatch)
    span = collector.start_span("thread:t")
    dispatch.node_started("thread", "t", span.span_id, None)
    return collector, dispatch, span.span_id


class TestDelivery:
    def test_the_protocol_is_optional(self) -> None:
        assert isinstance(_CheckSink(), CheckResultSink)
        assert isinstance(_PlainSink(), TelemetrySink)
        assert not isinstance(_PlainSink(), CheckResultSink)

    def test_each_taker_gets_it_once_and_others_nothing(self) -> None:
        plain, one, two = _PlainSink(), _CheckSink("one"), _CheckSink("two")
        collector, _, span_id = _collector(plain, one, two)
        collector.record_check(span_id, _rule())
        assert one.seen() == two.seen() == [("t", "r", "passed")]
        assert one.checks[0].node_kind == "thread"
        assert plain.calls == []

    def test_under_an_action_it_names_the_node(self) -> None:
        sink = _CheckSink()
        collector, _, span_id = _collector(sink)
        action = collector.start_span("validation", parent_span_id=span_id)
        collector.record_check(action.span_id, _rule())
        assert sink.seen() == [("t", "r", "passed")]

    @pytest.mark.parametrize(("redact", "masked"), [(True, True), (False, False)])
    def test_strings_go_through_the_redactor(self, redact: bool, masked: bool) -> None:
        sink = _CheckSink()
        collector, _, span_id = _collector(sink, redact=redact)
        collector.record_check(span_id, _rule("password = 'hunter2'"))
        assert ("hunter2" not in str(sink.checks[0].expression)) is masked

    def test_a_failing_sink_is_isolated(self) -> None:
        broken, good = _CheckSink("broken", broken=True), _CheckSink("good")
        collector, dispatch, span_id = _collector(broken, good)
        collector.record_check(span_id, _rule())
        collector.record_check(span_id, _rule())
        assert len(good.checks) == 2
        [failure] = dispatch.take_failures()
        assert (failure.code, "'broken'" in failure.message) == ("E120", True)

    def test_without_a_dispatcher_it_goes_nowhere(self) -> None:
        SpanCollector(TRACE).record_check(None, _rule())


# ---------------------------------------------------------------------------
# Whole runs
# ---------------------------------------------------------------------------


def _gate(name: str, expr: str = "1 = 0", **fields: Any) -> dict[str, Any]:
    return {
        "type": "quality_gate",
        "name": name,
        "check": "expression",
        "expr": expr,
        "on_failure": "warn",
        **fields,
    }


def _rule_config(name: str, expr: str, on_failure: str) -> dict[str, Any]:
    return {"name": name, "expr": expr, "on_failure": on_failure}


@pytest.mark.spark
class TestRuns:
    """Spans are off unless a test says otherwise, and the sink has the least verbose level."""

    @pytest.fixture(scope="class")
    def source(self, spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
        path = tmp_path_factory.mktemp("checks") / "src"
        spark.createDataFrame([(1, -1), (2, 5)], ["id", "v"]).write.format("delta").save(str(path))
        return path

    @staticmethod
    def _run(
        spark: SparkSession,
        base: Path,
        source: Path,
        threads: dict[str, dict[str, Any]],
        *,
        loom: dict[str, Any] | None = None,
        weave: dict[str, Any] | None = None,
        spans: bool = False,
    ) -> tuple[Any, _CheckSink]:
        root = write_project(base / "p.weevr", telemetry={"spans": spans})
        for name, blocks in threads.items():
            write_document(
                root / f"{name}.thread",
                {
                    "config_version": "2.0",
                    "name": name,
                    "sources": {"main": {"type": "delta", "alias": str(source)}},
                    "target": {"path": str(base / "out" / name)},
                    "write": {"mode": "overwrite"},
                    **blocks,
                },
            )
        refs = [{"ref": f"{name}.thread"} for name in threads]
        write_document(
            root / "w.weave", {"config_version": "2.0", "threads": refs, **(weave or {})}
        )
        write_document(
            root / "l.loom",
            {"config_version": "2.0", "weaves": [{"ref": "w.weave"}], **(loom or {})},
        )
        sink = _CheckSink()
        return Context(spark, str(root), sinks=[sink]).run("l.loom"), sink

    @pytest.mark.parametrize("spans", [True, False])
    def test_every_kind_at_every_level(
        self, spark: SparkSession, tmp_path: Path, source: Path, spans: bool
    ) -> None:
        thread = {
            "validations": [
                _rule_config("positive", "v > 0", "warn"),
                _rule_config("ghost", "no_such > 0", "warn"),
            ],
            "assertions": [{"type": "expression", "expr": "count(*) = 2"}],
            "post_steps": [_gate("t-post", expr="1 = 1")],
        }
        result, sink = self._run(
            spark,
            tmp_path,
            source,
            {"a": thread},
            loom={"pre_steps": [_gate("l-pre")]},
            weave={"post_steps": [_gate("w-post", expr="no_fn()")]},
            spans=spans,
        )
        assert result.status == "success"
        assert sink.seen() == [
            ("l", "l-pre", "failed"),
            ("l/w/a", "positive", "failed"),
            ("l/w/a", "ghost", "errored"),
            ("l/w/a", "expression", "passed"),
            ("l/w/a", "t-post", "passed"),
            ("l/w", "w-post", "errored"),
        ]
        assert [c.node_kind for c in sink.checks] == ["loom", *["thread"] * 4, "weave"]
        ghost = sink.checks[2]
        assert ghost.message is not None and "ghost" in ghost.message
        assert sink.checks[3].expression == "count(*) = 2"
        assert sink.checks[0].expression == "1 = 0"
        broken = sink.checks[5]
        assert broken.expression == "no_fn()"
        assert broken.message is not None and "no_fn" in broken.message

    @pytest.mark.parametrize("level", ["loom", "weave", "thread"])
    def test_a_gate_that_aborts_is_delivered_with_those_before_it(
        self, spark: SparkSession, tmp_path: Path, source: Path, level: str
    ) -> None:
        gates = {"pre_steps": [_gate("soft"), _gate("hard", on_failure="abort"), _gate("late")]}
        result, sink = self._run(
            spark,
            tmp_path,
            source,
            {"a": gates if level == "thread" else {}},
            loom=gates if level == "loom" else None,
            weave=gates if level == "weave" else None,
        )
        assert result.status == "failure"
        path = {"loom": "l", "weave": "l/w", "thread": "l/w/a"}[level]
        assert sink.seen() == [(path, "soft", "failed"), (path, "hard", "failed")]
        assert [c.blocking for c in sink.checks] == [False, True]

    def test_an_aborting_rule_is_delivered_with_its_siblings(
        self, spark: SparkSession, tmp_path: Path, source: Path
    ) -> None:
        rules = [
            _rule_config("positive", "v > 0", "abort"),
            _rule_config("has_id", "id > 0", "quarantine"),
        ]
        result, sink = self._run(spark, tmp_path, source, {"a": {"validations": rules}})
        assert result.status == "failure"
        assert [(c.check_name, c.status, c.rows_failed) for c in sink.checks] == [
            ("positive", "failed", 1),
            ("has_id", "passed", 0),
        ]

    @pytest.mark.parametrize("on_failure", ["quarantine", "abort"])
    def test_an_unevaluable_rule_is_delivered_alone(
        self, spark: SparkSession, tmp_path: Path, source: Path, on_failure: str
    ) -> None:
        rules = [
            _rule_config("has_id", "id > 0", "quarantine"),
            _rule_config("ghost", "no_such > 0", on_failure),
        ]
        result, sink = self._run(spark, tmp_path, source, {"a": {"validations": rules}})
        assert result.status == "failure"
        assert sink.seen() == [("l/w/a", "ghost", "errored")]
        assert sink.checks[0].blocking is True
        assert sink.checks[0].rows_failed is None

    def test_parallel_threads_each_name_their_own_node(
        self, spark: SparkSession, tmp_path: Path, source: Path
    ) -> None:
        names = ["a", "b", "c"]
        threads = {
            n: {
                "pre_steps": [_gate(f"gate-{n}")],
                "validations": [_rule_config(f"rule-{n}", "v > 0", "warn")],
            }
            for n in names
        }
        _, sink = self._run(spark, tmp_path, source, threads)
        for n in names:
            own = [row for row in sink.seen() if row[0] == f"l/w/{n}"]
            assert own == [
                (f"l/w/{n}", f"gate-{n}", "failed"),
                (f"l/w/{n}", f"rule-{n}", "failed"),
            ]
        assert len(sink.checks) == 6
