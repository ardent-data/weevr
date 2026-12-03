"""Unit tests for the execution planner — DAG construction, cycle detection, and cache analysis.

All tests are fast (no Spark required). Thread objects are constructed directly
from dicts using model_validate with controlled source and target paths.
"""

import pytest

from weevr.engine.planner import (
    ExecutionPlan,
    build_plan,
    build_producer_map,
    find_in_run_producers,
    resolve_lookup_names,
)
from weevr.errors.exceptions import ConfigError
from weevr.model.lookup import Lookup
from weevr.model.source import Source
from weevr.model.thread import Thread
from weevr.model.weave import ConditionSpec, ThreadEntry

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_thread(
    name: str,
    source_aliases: list[str] | None = None,
    target_alias: str | None = None,
    target_path: str | None = None,
    cache: bool | None = None,
) -> Thread:
    """Create a minimal Thread with controlled source/target paths for DAG testing."""
    sources: dict = {}
    if source_aliases:
        for alias in source_aliases:
            sources[alias] = {"type": "delta", "alias": alias}
    else:
        # Every thread needs at least one source
        sources["_default"] = {"type": "delta", "alias": "_default_src"}

    target: dict = {"alias": target_alias or f"test.{name}"}
    if target_path:
        target["path"] = target_path

    data: dict = {
        "name": name,
        "config_version": "2.0",
        "sources": sources,
        "target": target,
    }
    if cache is not None:
        data["cache"] = cache
    return Thread.model_validate(data)


def _entries(*names: str) -> list[ThreadEntry]:
    """Create a list of plain ThreadEntry objects (no explicit deps)."""
    return [ThreadEntry(name=n) for n in names]


def _entry_with_deps(name: str, deps: list[str]) -> ThreadEntry:
    return ThreadEntry(name=name, dependencies=deps)


# ---------------------------------------------------------------------------
# DAG construction tests
# ---------------------------------------------------------------------------


class TestDAGConstruction:
    def test_linear_chain_infers_dependency(self):
        """A writes to 'table_x'; B reads from 'table_x' → B depends on A."""
        threads = {
            "A": _make_thread("A", target_alias="table_x"),
            "B": _make_thread("B", source_aliases=["table_x"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert "A" in plan.dependencies["B"]
        assert plan.inferred_dependencies["B"] == ["A"]

    def test_diamond_dependency(self):
        """A → {B, C} → D: B and C depend on A, D depends on B and C."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"], target_alias="out_b"),
            "C": _make_thread("C", source_aliases=["out_a"], target_alias="out_c"),
            "D": _make_thread("D", source_aliases=["out_b", "out_c"]),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C", "D"))
        assert "A" in plan.dependencies["B"]
        assert "A" in plan.dependencies["C"]
        assert "B" in plan.dependencies["D"]
        assert "C" in plan.dependencies["D"]

    def test_independent_threads_have_no_dependencies(self):
        """Three threads with no shared paths have no inferred dependencies."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", target_alias="out_b"),
            "C": _make_thread("C", target_alias="out_c"),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C"))
        assert plan.dependencies["A"] == []
        assert plan.dependencies["B"] == []
        assert plan.dependencies["C"] == []

    def test_explicit_dependency_only_no_path_overlap(self):
        """Explicit dependency is honoured even when paths don't overlap."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", target_alias="out_b"),
        }
        entries = [ThreadEntry(name="A"), _entry_with_deps("B", ["A"])]
        plan = build_plan("w", threads, entries)
        assert "A" in plan.dependencies["B"]
        assert "A" in plan.explicit_dependencies["B"]

    def test_mixed_inferred_and_explicit_dependencies_merged(self):
        """When inferred and explicit deps exist, they are merged without duplicates."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", target_alias="out_b"),
            "C": _make_thread("C", source_aliases=["out_a"]),
        }
        # C already infers dep on A; also explicitly declares dep on B
        entries = [ThreadEntry(name="A"), ThreadEntry(name="B"), _entry_with_deps("C", ["B"])]
        plan = build_plan("w", threads, entries)
        assert "A" in plan.dependencies["C"]
        assert "B" in plan.dependencies["C"]
        assert "A" in plan.inferred_dependencies["C"]
        assert "B" in plan.explicit_dependencies["C"]
        # No duplicates
        assert len(plan.dependencies["C"]) == len(set(plan.dependencies["C"]))

    def test_explicit_dep_on_nonexistent_thread_raises(self):
        """Referencing a non-existent thread in explicit deps raises ConfigError."""
        threads = {"A": _make_thread("A")}
        entries = [_entry_with_deps("A", ["ghost"])]
        with pytest.raises(ConfigError, match="ghost"):
            build_plan("w", threads, entries)

    def test_single_thread_no_dependencies(self):
        """A weave with one thread produces a trivial plan with no deps."""
        threads = {"A": _make_thread("A", target_alias="out_a")}
        plan = build_plan("w", threads, _entries("A"))
        assert plan.dependencies["A"] == []
        assert plan.execution_order == [["A"]]


# ---------------------------------------------------------------------------
# Cycle detection tests
# ---------------------------------------------------------------------------


class TestCycleDetection:
    def test_direct_cycle_raises_config_error(self):
        """A → B → A raises ConfigError with cycle path in message."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"], target_alias="out_b"),
        }
        # Add explicit dep to force B → A as well
        entries = [ThreadEntry(name="A", dependencies=["B"]), ThreadEntry(name="B")]
        with pytest.raises(ConfigError, match="Circular dependency"):
            build_plan("w", threads, entries)

    def test_alias_inferred_cycle_raises_config_error(self):
        """Each thread reads the other's target — a cycle from inference alone."""
        threads = {
            "A": _make_thread("A", source_aliases=["out_b"], target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"], target_alias="out_b"),
        }
        with pytest.raises(ConfigError, match="Circular dependency"):
            build_plan("w", threads, _entries("A", "B"))

    def test_indirect_cycle_raises_config_error(self):
        """A → B → C → A raises ConfigError."""
        threads = {
            "A": _make_thread("A"),
            "B": _make_thread("B"),
            "C": _make_thread("C"),
        }
        entries = [
            _entry_with_deps("A", ["C"]),
            _entry_with_deps("B", ["A"]),
            _entry_with_deps("C", ["B"]),
        ]
        with pytest.raises(ConfigError, match="Circular dependency"):
            build_plan("w", threads, entries)

    def test_self_dependency_raises_config_error(self):
        """A → A (self-loop) raises ConfigError."""
        threads = {"A": _make_thread("A")}
        entries = [_entry_with_deps("A", ["A"])]
        with pytest.raises(ConfigError, match="Circular dependency"):
            build_plan("w", threads, entries)

    def test_no_cycle_passes(self):
        """A valid DAG without cycles does not raise."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert plan is not None

    def test_cycle_error_message_contains_path(self):
        """Cycle error message includes the cycle path."""
        threads = {
            "X": _make_thread("X"),
            "Y": _make_thread("Y"),
        }
        entries = [_entry_with_deps("X", ["Y"]), _entry_with_deps("Y", ["X"])]
        with pytest.raises(ConfigError) as exc_info:
            build_plan("w", threads, entries)
        assert "→" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Topological sort tests
# ---------------------------------------------------------------------------


class TestTopologicalSort:
    def test_linear_chain_produces_sequential_groups(self):
        """A → B → C produces [[A], [B], [C]]."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"], target_alias="out_b"),
            "C": _make_thread("C", source_aliases=["out_b"]),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C"))
        assert plan.execution_order == [["A"], ["B"], ["C"]]

    def test_diamond_produces_correct_groups(self):
        """A → {B, C} → D produces [[A], [B, C], [D]]."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"], target_alias="out_b"),
            "C": _make_thread("C", source_aliases=["out_a"], target_alias="out_c"),
            "D": _make_thread("D", source_aliases=["out_b", "out_c"]),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C", "D"))
        assert plan.execution_order[0] == ["A"]
        assert sorted(plan.execution_order[1]) == ["B", "C"]
        assert plan.execution_order[2] == ["D"]

    def test_independent_threads_in_single_group(self):
        """Three independent threads produce a single parallel group."""
        threads = {
            "A": _make_thread("A"),
            "B": _make_thread("B"),
            "C": _make_thread("C"),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C"))
        assert len(plan.execution_order) == 1
        assert sorted(plan.execution_order[0]) == ["A", "B", "C"]

    def test_single_thread_produces_single_group(self):
        """A weave with one thread produces [[thread]]."""
        threads = {"X": _make_thread("X")}
        plan = build_plan("w", threads, _entries("X"))
        assert plan.execution_order == [["X"]]


# ---------------------------------------------------------------------------
# Cache analysis tests
# ---------------------------------------------------------------------------


class TestCacheAnalysis:
    def test_thread_with_two_consumers_is_cache_target(self):
        """A thread whose output feeds 2+ threads is in cache_targets."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C"))
        assert "A" in plan.cache_targets

    def test_thread_with_one_consumer_not_in_cache_targets(self):
        """A thread with only one consumer is not cached."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert "A" not in plan.cache_targets

    def test_thread_with_no_consumers_not_in_cache_targets(self):
        """A leaf thread with no consumers is not cached."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
        }
        plan = build_plan("w", threads, _entries("A"))
        assert "A" not in plan.cache_targets

    def test_cache_false_suppresses_auto_caching(self):
        """Thread with cache=False is excluded from cache_targets even with 2+ consumers."""
        threads = {
            "A": _make_thread("A", target_alias="out_a", cache=False),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C"))
        assert "A" not in plan.cache_targets

    def test_cache_true_with_single_consumer_not_cached(self):
        """Thread with cache=True but only one consumer is not auto-cached (cache=True
        is reserved for future forced-caching; current planner only caches 2+ consumers)."""
        # Note: cache=True prevents suppression but doesn't force with 1 consumer.
        # The planner only suppresses on cache=False; multi-consumer is still the threshold.
        threads = {
            "A": _make_thread("A", target_alias="out_a", cache=True),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        # cache=True does not override the "2+ consumers" threshold
        assert "A" not in plan.cache_targets


# ---------------------------------------------------------------------------
# ExecutionPlan inspectability tests
# ---------------------------------------------------------------------------


class TestExecutionPlanInspectability:
    def test_plan_exposes_dependency_graph(self):
        """ExecutionPlan.dependencies is accessible and correct."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert isinstance(plan.dependencies, dict)
        assert "A" in plan.dependencies["B"]

    def test_plan_exposes_parallel_groups(self):
        """ExecutionPlan.execution_order exposes parallel groups."""
        threads = {
            "A": _make_thread("A"),
            "B": _make_thread("B"),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert isinstance(plan.execution_order, list)
        assert all(isinstance(g, list) for g in plan.execution_order)

    def test_plan_exposes_cache_decisions(self):
        """ExecutionPlan.cache_targets is accessible and contains correct threads."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B", "C"))
        assert isinstance(plan.cache_targets, list)
        assert "A" in plan.cache_targets

    def test_plan_exposes_inferred_vs_explicit_split(self):
        """Plan exposes inferred and explicit dependency dicts separately."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
            "C": _make_thread("C"),
        }
        entries = [ThreadEntry(name="A"), ThreadEntry(name="B"), _entry_with_deps("C", ["A"])]
        plan = build_plan("w", threads, entries)
        # B's dep on A is inferred
        assert "A" in plan.inferred_dependencies["B"]
        assert "A" not in plan.explicit_dependencies["B"]
        # C's dep on A is explicit
        assert "A" in plan.explicit_dependencies["C"]
        assert "A" not in plan.inferred_dependencies["C"]

    def test_plan_is_immutable(self):
        """ExecutionPlan is a FrozenBase and cannot be mutated."""
        from pydantic import ValidationError

        threads = {"A": _make_thread("A")}
        plan = build_plan("w", threads, _entries("A"))
        with pytest.raises((ValidationError, TypeError)):
            plan.weave_name = "other"  # type: ignore[misc]

    def test_plan_dependents_is_reverse_of_dependencies(self):
        """plan.dependents is the exact reverse of plan.dependencies."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert "B" in plan.dependents["A"]
        assert plan.dependents["B"] == []

    def test_path_normalization_strips_trailing_slash(self):
        """Paths with trailing slashes are normalized for matching."""
        threads = {
            "A": _make_thread("A", target_alias="lakehouse/table_x/"),
            "B": _make_thread("B", source_aliases=["lakehouse/table_x"]),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert "A" in plan.dependencies["B"]


# ---------------------------------------------------------------------------
# Helpers — lookups
# ---------------------------------------------------------------------------


def _make_lookup(alias: str, materialize: bool = True) -> Lookup:
    """Create a minimal Lookup pointing at the given source alias."""
    return Lookup(source=Source(type="delta", alias=alias), materialize=materialize)


def _make_thread_with_lookup(
    name: str,
    lookup_name: str,
    target_alias: str | None = None,
    source_aliases: list[str] | None = None,
) -> Thread:
    """Create a Thread with a lookup-based source."""
    sources: dict = {}
    if source_aliases:
        for alias in source_aliases:
            sources[alias] = {"type": "delta", "alias": alias}
    sources[f"lk_{lookup_name}"] = {"lookup": lookup_name}

    target: dict = {"alias": target_alias or f"test.{name}"}

    return Thread.model_validate(
        {
            "name": name,
            "config_version": "2.0",
            "sources": sources,
            "target": target,
        }
    )


# ---------------------------------------------------------------------------
# Lookup dependency inference tests
# ---------------------------------------------------------------------------


class TestLookupDependencyInference:
    def test_lookup_creates_implicit_dependency(self):
        """Thread A produces data → lookup reads it → Thread B consumes lookup → B depends on A."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": _make_thread_with_lookup("B", "cust_lookup"),
        }
        lookups = {"cust_lookup": _make_lookup("silver.dim_customer")}
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        assert "A" in plan.dependencies["B"]

    def test_consumer_moves_to_later_group(self):
        """Lookup-mediated dep forces consumer into a later group than producer."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": _make_thread_with_lookup("B", "cust_lookup"),
        }
        lookups = {"cust_lookup": _make_lookup("silver.dim_customer")}
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        assert plan.execution_order == [["A"], ["B"]]

    def test_external_lookup_scheduled_at_group_0(self):
        """Lookup with no producer thread is scheduled at group 0."""
        threads = {"A": _make_thread_with_lookup("A", "ext_lookup")}
        lookups = {"ext_lookup": _make_lookup("external.ref_table")}
        plan = build_plan("w", threads, _entries("A"), lookups=lookups)
        assert plan.lookup_schedule is not None
        assert 0 in plan.lookup_schedule
        assert "ext_lookup" in plan.lookup_schedule[0]

    def test_internal_lookup_scheduled_after_producer(self):
        """Lookup whose source is produced by thread in group 0 → scheduled at group 1."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": _make_thread_with_lookup("B", "cust_lookup"),
        }
        lookups = {"cust_lookup": _make_lookup("silver.dim_customer")}
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        assert plan.lookup_schedule is not None
        assert 1 in plan.lookup_schedule
        assert "cust_lookup" in plan.lookup_schedule[1]
        # Should not be at group 0
        assert "cust_lookup" not in plan.lookup_schedule.get(0, [])

    def test_mixed_external_and_internal_lookups(self):
        """External lookup at group 0, internal lookup at producer_group + 1."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": _make_thread_with_lookup("B", "cust_lookup"),
        }
        lookups = {
            "cust_lookup": _make_lookup("silver.dim_customer"),
            "ext_ref": _make_lookup("external.codes"),
        }
        # B also has a normal source for ext_ref — but the lookup schedule is about lookups
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        assert plan.lookup_schedule is not None
        assert "ext_ref" in plan.lookup_schedule.get(0, [])
        assert "cust_lookup" in plan.lookup_schedule.get(1, [])

    def test_cycle_through_lookup_raises(self):
        """Circular dependency through a lookup is caught."""
        # A produces silver.dim → lookup reads silver.dim → B consumes lookup
        # B produces silver.fact → A reads silver.fact
        # This creates: A → B (via lookup) and B → A (via source) = cycle
        threads = {
            "A": _make_thread("A", target_alias="silver.dim", source_aliases=["silver.fact"]),
            "B": _make_thread_with_lookup("B", "dim_lk", target_alias="silver.fact"),
        }
        lookups = {"dim_lk": _make_lookup("silver.dim")}
        with pytest.raises(ConfigError, match="Circular dependency"):
            build_plan("w", threads, _entries("A", "B"), lookups=lookups)

    def test_no_lookups_schedule_is_none(self):
        """Without lookups, lookup_schedule is None."""
        threads = {"A": _make_thread("A")}
        plan = build_plan("w", threads, _entries("A"))
        assert plan.lookup_schedule is None

    def test_non_materialized_lookup_excluded_from_schedule(self):
        """Lookup with materialize=False is not in the schedule."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim"),
            "B": _make_thread_with_lookup("B", "dim_lk"),
        }
        lookups = {"dim_lk": _make_lookup("silver.dim", materialize=False)}
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        assert plan.lookup_schedule is not None
        # Schedule should be empty (no materialized lookups)
        all_scheduled = [lk for lks in plan.lookup_schedule.values() for lk in lks]
        assert "dim_lk" not in all_scheduled

    def test_lookup_producers_populated(self):
        """build_plan populates lookup_producers with producer thread mappings."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": _make_thread_with_lookup("B", "cust_lookup"),
        }
        lookups = {"cust_lookup": _make_lookup("silver.dim_customer")}
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        assert plan.lookup_producers is not None
        assert plan.lookup_producers["cust_lookup"] == "A"

    def test_lookup_producers_external_is_none(self):
        """External lookups have None as their producer."""
        threads = {"A": _make_thread_with_lookup("A", "ext_lookup")}
        lookups = {"ext_lookup": _make_lookup("external.ref_table")}
        plan = build_plan("w", threads, _entries("A"), lookups=lookups)
        assert plan.lookup_producers is not None
        assert plan.lookup_producers["ext_lookup"] is None

    def test_lookup_consumers_populated(self):
        """build_plan populates lookup_consumers with consuming threads."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim_customer"),
            "B": _make_thread_with_lookup("B", "cust_lookup"),
            "C": _make_thread_with_lookup("C", "cust_lookup"),
        }
        lookups = {"cust_lookup": _make_lookup("silver.dim_customer")}
        plan = build_plan("w", threads, _entries("A", "B", "C"), lookups=lookups)
        assert plan.lookup_consumers is not None
        assert sorted(plan.lookup_consumers["cust_lookup"]) == ["B", "C"]

    def test_lookup_fields_none_without_lookups(self):
        """Without lookups, lookup_producers and lookup_consumers are None."""
        threads = {"A": _make_thread("A")}
        plan = build_plan("w", threads, _entries("A"))
        assert plan.lookup_producers is None
        assert plan.lookup_consumers is None

    def test_lookup_dep_still_inferred_when_not_materialized(self):
        """Even non-materialized lookups create implicit dependencies for ordering."""
        threads = {
            "A": _make_thread("A", target_alias="silver.dim"),
            "B": _make_thread_with_lookup("B", "dim_lk"),
        }
        lookups = {"dim_lk": _make_lookup("silver.dim", materialize=False)}
        plan = build_plan("w", threads, _entries("A", "B"), lookups=lookups)
        # B still depends on A via the lookup
        assert "A" in plan.dependencies["B"]
        assert plan.execution_order == [["A"], ["B"]]


# ---------------------------------------------------------------------------
# Duplicate-target detection tests
# ---------------------------------------------------------------------------


def _make_resolving_thread(
    name: str,
    lookup_name: str,
    *,
    batch: bool = False,
    in_with: bool = False,
    bound: dict[str, str] | None = None,
    own_lookups: dict[str, Lookup] | None = None,
) -> Thread:
    """A thread that uses ``lookup_name`` only through a resolve step."""
    params: dict = {"name": "sk", "match": "code", "pk": "sk"}
    resolve = (
        {"batch": [{**params, "lookup": lookup_name}]}
        if batch
        else {**params, "lookup": lookup_name}
    )
    sources: dict = {"main": {"type": "delta", "alias": f"raw.{name}"}}
    for alias, lk in (bound or {}).items():
        sources[alias] = {"lookup": lk}
    data: dict = {
        "name": name,
        "config_version": "2.0",
        "sources": sources,
        "target": {"alias": f"test.{name}"},
    }
    if in_with:
        data["with"] = {"keyed": {"from": "main", "steps": [{"resolve": resolve}]}}
    else:
        data["steps"] = [{"resolve": resolve}]
    if own_lookups:
        data["lookups"] = own_lookups
    return Thread.model_validate(data)


class TestResolveLookupConsumers:
    """A thread that names a lookup only in resolve is still that lookup's consumer."""

    @staticmethod
    def _plan(consumer: Thread) -> ExecutionPlan:
        threads = {"A": _make_thread("A", target_alias="silver.dim_customer"), "B": consumer}
        lookups = {"cust_lookup": _make_lookup("silver.dim_customer")}
        return build_plan("w", threads, _entries("A", "B"), lookups=lookups)

    @pytest.mark.parametrize(
        "kwargs", [{}, {"batch": True}, {"in_with": True}], ids=["single", "batch", "with"]
    )
    def test_resolve_by_name_depends_on_producer(self, kwargs: dict) -> None:
        plan = self._plan(_make_resolving_thread("B", "cust_lookup", **kwargs))
        assert "A" in plan.dependencies["B"]
        assert plan.execution_order == [["A"], ["B"]]
        assert plan.lookup_consumers == {"cust_lookup": ["B"]}
        assert plan.lookup_schedule is not None
        assert "cust_lookup" in plan.lookup_schedule[1]

    def test_resolve_naming_a_bound_alias_counts_the_bound_lookup(self) -> None:
        consumer = _make_resolving_thread("B", "fk", bound={"fk": "cust_lookup"})
        plan = self._plan(consumer)
        assert plan.lookup_consumers == {"cust_lookup": ["B"]}
        assert "A" in plan.dependencies["B"]

    def test_unknown_resolve_name_is_not_a_lookup(self) -> None:
        plan = self._plan(_make_resolving_thread("B", "nope"))
        assert plan.lookup_consumers == {"cust_lookup": []}
        assert "A" not in plan.dependencies["B"]

    def test_thread_lookup_shadowing_weave_lookup_still_waits(self) -> None:
        """Over-dependency by design: the planner sees only weave lookups."""
        consumer = _make_resolving_thread(
            "B", "cust_lookup", own_lookups={"cust_lookup": _make_lookup("external.other")}
        )
        assert "A" in self._plan(consumer).dependencies["B"]


class TestResolveLookupNames:
    def test_collects_single_batch_and_with_names(self) -> None:
        thread = Thread.model_validate(
            {
                "name": "t",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": "raw.t"}},
                "steps": [
                    {"resolve": {"name": "a", "lookup": "one", "match": "c", "pk": "sk"}},
                    {
                        "resolve": {
                            "batch": [{"name": "b", "lookup": "two", "match": "c", "pk": "sk"}]
                        }
                    },
                ],
                "with": {
                    "w": {
                        "from": "main",
                        "steps": [
                            {"resolve": {"name": "c", "lookup": "three", "match": "c", "pk": "sk"}}
                        ],
                    }
                },
                "target": {"alias": "test.t"},
            }
        )
        assert resolve_lookup_names(thread) == {"one", "two", "three"}


class TestDuplicateTargets:
    """Two threads writing the same target must never race (GH #183)."""

    def test_unordered_duplicate_alias_raises(self):
        """Two no-dependency threads with the same target alias are rejected."""
        threads = {
            "load_jan": _make_thread("load_jan", target_alias="sales.monthly"),
            "load_feb": _make_thread("load_feb", target_alias="sales.monthly"),
        }
        with pytest.raises(ConfigError, match=r"load_feb.*load_jan"):
            build_plan("w", threads, _entries("load_jan", "load_feb"))

    def test_error_names_target_weave_and_remediation(self):
        """The error message carries the shared target, weave name, and guidance."""
        threads = {
            "load_jan": _make_thread("load_jan", target_alias="sales.monthly"),
            "load_feb": _make_thread("load_feb", target_alias="sales.monthly"),
        }
        with pytest.raises(ConfigError) as exc_info:
            build_plan("nightly", threads, _entries("load_jan", "load_feb"))
        message = str(exc_info.value)
        assert "sales.monthly" in message
        assert "nightly" in message
        assert "explicit dependencies" in message

    def test_alias_vs_path_duplicate_raises(self):
        """A target alias on one thread and an identical path on another collide."""
        path_only_target = Thread.model_validate(
            {
                "name": "B",
                "config_version": "2.0",
                "sources": {"_default": {"type": "delta", "alias": "_default_src"}},
                "target": {"path": "sales.monthly"},
            }
        )
        threads = {
            "A": _make_thread("A", target_alias="sales.monthly"),
            "B": path_only_target,
        }
        with pytest.raises(ConfigError, match="sales.monthly"):
            build_plan("w", threads, _entries("A", "B"))

    def test_three_unordered_writers_all_named(self):
        """Every writer of the shared target appears in the error message."""
        threads = {
            "A": _make_thread("A", target_alias="dup_x"),
            "B": _make_thread("B", target_alias="dup_x"),
            "C": _make_thread("C", target_alias="dup_x"),
        }
        with pytest.raises(ConfigError) as exc_info:
            build_plan("w", threads, _entries("A", "B", "C"))
        message = str(exc_info.value)
        assert "A" in message and "B" in message and "C" in message

    def test_distinct_targets_unaffected(self):
        """Weaves without duplicate targets plan exactly as before."""
        threads = {
            "A": _make_thread("A", target_alias="out_a"),
            "B": _make_thread("B", source_aliases=["out_a"], target_alias="out_b"),
        }
        plan = build_plan("w", threads, _entries("A", "B"))
        assert plan.execution_order == [["A"], ["B"]]

    def test_explicitly_ordered_pair_allowed(self):
        """An explicit dependency serializing the writers makes the plan legal."""
        threads = {
            "load_jan": _make_thread("load_jan", target_alias="sales.monthly"),
            "load_feb": _make_thread("load_feb", target_alias="sales.monthly"),
        }
        entries = [ThreadEntry(name="load_jan"), _entry_with_deps("load_feb", ["load_jan"])]
        plan = build_plan("w", threads, entries)
        assert plan.execution_order == [["load_jan"], ["load_feb"]]

    def test_consumer_depends_on_last_writer(self):
        """A downstream consumer of the shared target depends on the chain tail."""
        threads = {
            "load_jan": _make_thread("load_jan", target_alias="sales.monthly"),
            "load_feb": _make_thread("load_feb", target_alias="sales.monthly"),
            "report": _make_thread("report", source_aliases=["sales.monthly"]),
        }
        entries = [
            ThreadEntry(name="load_jan"),
            _entry_with_deps("load_feb", ["load_jan"]),
            ThreadEntry(name="report"),
        ]
        plan = build_plan("w", threads, entries)
        assert plan.inferred_dependencies["report"] == ["load_feb"]
        assert plan.execution_order == [["load_jan"], ["load_feb"], ["report"]]

    def test_three_writer_chain_allowed(self):
        """A three-writer chain via explicit deps plans with the tail as producer."""
        threads = {
            "A": _make_thread("A", target_alias="dup_x"),
            "B": _make_thread("B", target_alias="dup_x"),
            "C": _make_thread("C", target_alias="dup_x"),
            "reader": _make_thread("reader", source_aliases=["dup_x"]),
        }
        entries = [
            ThreadEntry(name="A"),
            _entry_with_deps("B", ["A"]),
            _entry_with_deps("C", ["B"]),
            ThreadEntry(name="reader"),
        ]
        plan = build_plan("w", threads, entries)
        assert plan.inferred_dependencies["reader"] == ["C"]
        assert plan.execution_order == [["A"], ["B"], ["C"], ["reader"]]

    def test_chain_through_intermediate_thread_allowed(self):
        """Ordering may pass transitively through a thread that writes elsewhere."""
        threads = {
            "A": _make_thread("A", target_alias="dup_x"),
            "X": _make_thread("X", target_alias="out_x"),
            "B": _make_thread("B", target_alias="dup_x"),
        }
        entries = [
            ThreadEntry(name="A"),
            _entry_with_deps("X", ["A"]),
            _entry_with_deps("B", ["X"]),
        ]
        plan = build_plan("w", threads, entries)
        assert plan.execution_order == [["A"], ["X"], ["B"]]

    def test_partial_order_still_raises(self):
        """Ordering only some of the writers is not enough — all must be chained."""
        threads = {
            "A": _make_thread("A", target_alias="dup_x"),
            "B": _make_thread("B", target_alias="dup_x"),
            "C": _make_thread("C", target_alias="dup_x"),
        }
        entries = [
            ThreadEntry(name="A"),
            _entry_with_deps("B", ["A"]),
            ThreadEntry(name="C"),
        ]
        with pytest.raises(ConfigError) as exc_info:
            build_plan("w", threads, entries)
        message = str(exc_info.value)
        assert "A" in message and "B" in message and "C" in message

    def test_lookup_producer_resolves_to_last_writer(self):
        """A lookup sourced from a duplicated target names the chain tail."""
        threads = {
            "load_jan": _make_thread("load_jan", target_alias="sales.monthly"),
            "load_feb": _make_thread("load_feb", target_alias="sales.monthly"),
        }
        entries = [ThreadEntry(name="load_jan"), _entry_with_deps("load_feb", ["load_jan"])]
        lookups = {"monthly": _make_lookup("sales.monthly")}
        plan = build_plan("w", threads, entries, lookups=lookups)
        assert plan.lookup_producers is not None
        assert plan.lookup_producers["monthly"] == "load_feb"


def _cond_entry(name: str, when: str = "${param.branch} == 'x'") -> ThreadEntry:
    return ThreadEntry(name=name, condition=ConditionSpec(when=when))


class TestConditionalWriterExemption:
    """Writers of one target are exempt from the rejection when every one
    of them carries a condition — conditions assert mutual exclusion."""

    def test_all_conditioned_writers_accepted(self):
        threads = {
            "load_full": _make_thread("load_full", target_alias="sales.monthly"),
            "load_incr": _make_thread("load_incr", target_alias="sales.monthly"),
        }
        entries = [_cond_entry("load_full"), _cond_entry("load_incr")]
        plan = build_plan("w", threads, entries)
        assert plan.conditional_target_writers == {"sales.monthly": ["load_full", "load_incr"]}

    def test_one_unconditioned_writer_still_raises(self):
        threads = {
            "load_full": _make_thread("load_full", target_alias="sales.monthly"),
            "load_incr": _make_thread("load_incr", target_alias="sales.monthly"),
        }
        entries = [_cond_entry("load_full"), ThreadEntry(name="load_incr")]
        with pytest.raises(ConfigError, match="explicit dependencies"):
            build_plan("w", threads, entries)

    def test_explicit_chain_exemption_takes_precedence(self):
        """A totally ordered writer pair keeps today's chain semantics even
        when conditions are also present — no conditional set is recorded."""
        threads = {
            "load_jan": _make_thread("load_jan", target_alias="sales.monthly"),
            "load_feb": _make_thread("load_feb", target_alias="sales.monthly"),
        }
        entries = [
            ThreadEntry(name="load_jan"),
            _entry_with_deps("load_feb", ["load_jan"]),
        ]
        plan = build_plan("w", threads, entries)
        assert plan.conditional_target_writers is None

    def test_three_conditioned_writers_accepted(self):
        threads = {
            "w1": _make_thread("w1", target_alias="sales.monthly"),
            "w2": _make_thread("w2", target_alias="sales.monthly"),
            "w3": _make_thread("w3", target_alias="sales.monthly"),
            "report": _make_thread("report", source_aliases=["sales.monthly"]),
        }
        entries = [
            _cond_entry("w1"),
            _cond_entry("w2"),
            _cond_entry("w3"),
            ThreadEntry(name="report"),
        ]
        plan = build_plan("w", threads, entries)
        assert plan.conditional_target_writers == {"sales.monthly": ["w1", "w2", "w3"]}
        assert set(plan.dependencies["report"]) == {"w1", "w2", "w3"}

    def test_consumer_depends_on_all_conditional_writers(self):
        threads = {
            "load_full": _make_thread("load_full", target_alias="sales.monthly"),
            "load_incr": _make_thread("load_incr", target_alias="sales.monthly"),
            "report": _make_thread("report", source_aliases=["sales.monthly"]),
        }
        entries = [
            _cond_entry("load_full"),
            _cond_entry("load_incr"),
            ThreadEntry(name="report"),
        ]
        plan = build_plan("w", threads, entries)
        assert set(plan.dependencies["report"]) == {"load_full", "load_incr"}
        groups = {name: idx for idx, group in enumerate(plan.execution_order) for name in group}
        assert groups["report"] > groups["load_full"]
        assert groups["report"] > groups["load_incr"]

    def test_aliased_writer_resolves_to_effective_name(self):
        """The conditional set is keyed by effective (as-aliased) names."""
        threads = {
            "load_full": _make_thread("load_full", target_alias="sales.monthly"),
            "variant": _make_thread("variant", target_alias="sales.monthly"),
        }
        entries = [
            _cond_entry("load_full"),
            ThreadEntry(
                name="load_incr",
                as_="variant",
                condition=ConditionSpec(when="${param.branch} == 'y'"),
            ),
        ]
        plan = build_plan("w", threads, entries)
        assert plan.conditional_target_writers == {"sales.monthly": ["load_full", "variant"]}

    def test_lookup_on_conditional_target_scheduled_after_all_writers(self):
        """A lookup reading the shared target materializes only after the
        LAST writer's group, and its consumers depend on every writer."""
        threads = {
            "gate": _make_thread("gate", target_alias="out_gate"),
            "load_full": _make_thread("load_full", target_alias="sales.monthly"),
            "load_incr": _make_thread("load_incr", target_alias="sales.monthly"),
            "consumer": _make_thread_with_lookup("consumer", "monthly"),
        }
        entries = [
            ThreadEntry(name="gate"),
            _cond_entry("load_full"),
            ThreadEntry(
                name="load_incr",
                condition=ConditionSpec(when="${param.branch} == 'y'"),
                dependencies=["gate"],
            ),
            ThreadEntry(name="consumer"),
        ]
        lookups = {"monthly": _make_lookup("sales.monthly")}
        plan = build_plan("w", threads, entries, lookups=lookups)

        groups = {name: idx for idx, group in enumerate(plan.execution_order) for name in group}
        assert groups["load_incr"] == 1  # forced later than load_full by the gate dep
        assert plan.lookup_schedule is not None
        scheduled_at = next(
            idx for idx, names in plan.lookup_schedule.items() if "monthly" in names
        )
        assert scheduled_at > groups["load_incr"]
        assert scheduled_at > groups["load_full"]
        assert {"load_full", "load_incr"} <= set(plan.dependencies["consumer"])


class TestExecutionPlanDisplay:
    """Tests for dag() and _repr_html_() on ExecutionPlan."""

    def _simple_plan(self) -> ExecutionPlan:
        return ExecutionPlan(
            weave_name="test_weave",
            threads=["a", "b"],
            dependencies={"a": [], "b": ["a"]},
            dependents={"a": ["b"], "b": []},
            execution_order=[["a"], ["b"]],
            cache_targets=[],
            inferred_dependencies={"a": [], "b": ["a"]},
            explicit_dependencies={"a": [], "b": []},
        )

    def test_dag_returns_diagram(self) -> None:
        from weevr.engine.display import DAGDiagram

        plan = self._simple_plan()
        diagram = plan.dag()
        assert isinstance(diagram, DAGDiagram)

    def test_dag_valid_svg(self) -> None:
        import xml.etree.ElementTree as ET

        plan = self._simple_plan()
        diagram = plan.dag()
        ET.fromstring(diagram.svg)

    def test_repr_html(self) -> None:
        plan = self._simple_plan()
        html_out = plan._repr_html_()
        assert "<svg" in html_out
        assert "<table" in html_out

    def test_repr_html_dependency_table(self) -> None:
        plan = self._simple_plan()
        html_out = plan._repr_html_()
        # Thread names appear in the HTML
        assert ">a<" in html_out
        assert ">b<" in html_out


class TestConnectionFormIdentity:
    """Connection-declared targets/sources join dependency + conflict analysis."""

    _CONN = {
        "lake": {
            "type": "onelake",
            "workspace": "ws-guid",
            "lakehouse": "lh-guid",
        }
    }

    def _producer(self) -> Thread:
        return Thread.model_validate(
            {
                "name": "producer",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
                "steps": [],
                "target": {"connection": "lake", "table": "shared_dim"},
                "connections": self._CONN,
            }
        )

    @staticmethod
    def _default_thread(name: str, source: dict, target: dict) -> Thread:
        return Thread.model_validate(
            {
                "name": name,
                "config_version": "2.0",
                "sources": {"main": source},
                "steps": [],
                "target": target,
            }
        )

    def test_table_only_reader_depends_on_table_only_writer_without_a_session(self):
        # No seed exists at plan time: the default table gets a symbolic identity.
        writer = self._default_thread(
            "writer", {"type": "delta", "alias": "raw.orders"}, {"table": "dim"}
        )
        reader = self._default_thread("reader", {"table": "dim"}, {"path": "/tmp/out"})
        plan = build_plan("w", {"writer": writer, "reader": reader}, _entries("writer", "reader"))
        assert "writer" in plan.dependencies["reader"]

    def test_default_tables_differ_by_schema(self):
        writer = self._default_thread(
            "writer", {"type": "delta", "alias": "raw.orders"}, {"table": "dim", "schema": "a"}
        )
        reader = self._default_thread(
            "reader", {"table": "dim", "schema": "b"}, {"path": "/tmp/out"}
        )
        plan = build_plan("w", {"writer": writer, "reader": reader}, _entries("writer", "reader"))
        assert "writer" not in plan.dependencies["reader"]

    def test_connection_reader_depends_on_connection_writer(self):
        consumer = Thread.model_validate(
            {
                "name": "consumer",
                "config_version": "2.0",
                "sources": {"main": {"connection": "lake", "table": "shared_dim"}},
                "steps": [],
                "target": {"path": "/tmp/out"},
                "connections": self._CONN,
            }
        )
        threads = {"producer": self._producer(), "consumer": consumer}
        plan = build_plan("w", threads, _entries("producer", "consumer"))
        assert "producer" in plan.dependencies["consumer"]
        # Sequential groups: the reader never shares a group with its writer
        producer_group = next(i for i, g in enumerate(plan.execution_order) if "producer" in g)
        consumer_group = next(i for i, g in enumerate(plan.execution_order) if "consumer" in g)
        assert consumer_group > producer_group

    def test_two_connection_writers_same_table_rejected(self):
        writer_b = Thread.model_validate(
            {
                "name": "writer_b",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": "raw.other"}},
                "steps": [],
                "target": {"connection": "lake", "table": "shared_dim"},
                "connections": self._CONN,
            }
        )
        threads = {"producer": self._producer(), "writer_b": writer_b}
        with pytest.raises(ConfigError):
            build_plan("w", threads, _entries("producer", "writer_b"))

    def test_path_reader_of_connection_writer_gets_edge(self):
        # A consumer declaring the literal abfss URI meets the connection
        # writer on the same normalized identity
        abfss = (
            "abfss://ws-guid@onelake.dfs.fabric.microsoft.com/lh-guid.Lakehouse/Tables/shared_dim"
        )
        consumer = Thread.model_validate(
            {
                "name": "consumer",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": abfss}},
                "steps": [],
                "target": {"path": "/tmp/out2"},
            }
        )
        threads = {"producer": self._producer(), "consumer": consumer}
        plan = build_plan("w", threads, _entries("producer", "consumer"))
        assert "producer" in plan.dependencies["consumer"]


class TestInRunProducers:
    """Run-wide producer map shared by validate and preview."""

    _CONN = TestConnectionFormIdentity._CONN

    def test_maps_target_paths_to_writers(self):
        threads = {
            "silver": _make_thread("silver", ["raw.orders"], target_alias="lake.silver_orders/"),
            "fact": _make_thread("fact", ["lake.silver_orders"], target_alias="lake.fact"),
        }
        assert build_producer_map(threads) == {
            "lake.silver_orders": ["silver"],
            "lake.fact": ["fact"],
        }

    def test_trailing_slash_on_source_still_matches(self):
        threads = {"silver": _make_thread("silver", ["raw"])}
        producers = build_producer_map(threads)
        assert find_in_run_producers("test.silver/", producers, reader="fact") == ["silver"]

    def test_reader_is_never_its_own_producer(self):
        threads = {"merge": _make_thread("merge", ["lake.dim"], target_alias="lake.dim")}
        producers = build_producer_map(threads)
        assert find_in_run_producers("lake.dim", producers, reader="merge") == []

    def test_unknown_path_has_no_producers(self):
        producers = build_producer_map({"a": _make_thread("a", ["x"], target_alias="lake.a")})
        assert find_in_run_producers("lake.other", producers, reader="b") == []

    def test_connection_form_writer_is_found_by_its_abfss_path(self):
        writer = Thread.model_validate(
            {
                "name": "writer",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": "raw.orders"}},
                "target": {"connection": "lake", "table": "shared_dim"},
                "connections": self._CONN,
            }
        )
        producers = build_producer_map({"writer": writer})
        (path,) = producers
        assert path.startswith("abfss://")
        assert find_in_run_producers(path, producers, reader="consumer") == ["writer"]

    def test_unresolvable_target_is_skipped(self):
        thread = Thread.model_validate(
            {
                "name": "broken",
                "config_version": "2.0",
                "sources": {"main": {"type": "delta", "alias": "raw"}},
                "target": {"connection": "nope", "table": "t"},
            }
        )
        assert build_producer_map({"broken": thread}) == {}
