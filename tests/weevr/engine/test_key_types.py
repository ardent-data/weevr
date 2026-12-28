"""Keys and change hashes come from the types the target stores, through ``execute_thread``.

One value gives one key whatever type it arrives in, as long as its target column holds it.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from quarantine_store import quarantined
from weevr.engine.executor import execute_thread
from weevr.errors import ExecutionError
from weevr.model.thread import Thread

from .test_drift_integration import CDC, ROUTES, Route

pytestmark = pytest.mark.spark

NAMED = "id {}, name string"
MERGE_ON_KEY: dict[str, Any] = {"mode": "merge", "match_keys": ["sk"]}
DAY = dt.date(2024, 1, 2)
MIDNIGHT = dt.datetime(2024, 1, 2)


def key(**settings: Any) -> dict[str, Any]:
    """A ``keys`` block whose surrogate key ``sk`` is made from ``id``."""
    encoding = settings.pop("hash_encoding", "canonical")
    return {
        "hash_encoding": encoding,
        "surrogate_key": {"name": "sk", "columns": ["id"], **settings},
    }


@pytest.fixture
def make(spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Build a :class:`Route` from thread blocks, with a source and target of its own."""

    def build(name: str = "keyed", target: dict[str, Any] | None = None, **blocks: Any) -> Route:
        root = tmp_path / name
        root.mkdir()
        # The CDC route adds its operation and ordering columns by name.
        route_name = "cdc" if "load" in blocks else name
        monkeypatch.setitem(ROUTES, route_name, blocks)
        route = Route(spark, root, route_name)
        route.target = dict(target or {})
        return route

    return build


def merging(make: Any, target: dict[str, Any] | None = None, **settings: Any) -> Route:
    """A thread that merges on its generated key."""
    return make(target=target, write=MERGE_ON_KEY, keys=key(**settings))


def names(route: Route) -> list[str]:
    return sorted(row["name"] for row in route.rows())


FITTING = [("double", 1.0, "int", 1), ("timestamp", MIDNIGHT, "date", DAY)]


class TestOneValueOneKey:
    """A value that arrives in another type finds the row it was stored as."""

    @pytest.mark.parametrize(("stored", "first", "arriving", "again"), FITTING)
    @pytest.mark.parametrize("encoding", ["canonical", "legacy"])
    def test_a_merge_on_the_key_updates_the_stored_row(
        self, make, stored, first, arriving, again, encoding
    ) -> None:
        route = merging(make, hash_encoding=encoding)
        route.run(NAMED.format(stored), (first, "a"))
        route.run(NAMED.format(arriving), (again, "b"))
        assert names(route) == ["b"]
        route.run(NAMED.format(stored), (first, "c"))
        assert names(route) == ["c"]

    @pytest.mark.parametrize(
        "settings",
        [{"algorithm": "copy"}, {"algorithm": "copy", "output": "string"}],
        ids=["copy", "copy-as-text"],
    )
    def test_copied_keys(self, make, settings) -> None:
        route = merging(make, **settings)
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (1, "b"))
        assert names(route) == ["b"]

    def test_joined_keys(self, make) -> None:
        keys = {
            "surrogate_key": {
                "name": "sk",
                "columns": ["id", "part"],
                "algorithm": "concat",
                "separator": "-",
            }
        }
        route = make(write=MERGE_ON_KEY, keys=keys)
        route.run("id double, part string, name string", (1.0, "x", "a"))
        route.run("id int, part string, name string", (1, "x", "b"))
        assert names(route) == ["b"]

    def test_additional_keys_and_a_key_made_from_a_copied_one(self, make) -> None:
        keys = {
            "surrogate_key": {"name": "sk", "columns": ["id"], "algorithm": "copy"},
            "additional_keys": {
                "other": {"columns": ["id"]},
                "chained": {"columns": ["sk"]},
            },
        }
        route = make(write={"mode": "append"}, keys=keys)
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (1, "b"))
        rows = route.rows()
        assert len(rows) == 2
        assert len({(r["sk"], r["other"], r["chained"]) for r in rows}) == 1

    def test_append(self, make) -> None:
        route = make(write={"mode": "append"}, keys=key())
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (1, "b"))
        assert len(route.rows()) == 2
        assert len({row["sk"] for row in route.rows()}) == 1

    def test_cdc(self, make) -> None:
        route = make(write=MERGE_ON_KEY, load=CDC, keys=key())
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (1, "b"))
        assert names(route) == ["b"]

    def test_nested_fields_are_matched_by_name(self, make) -> None:
        route = merging(make)
        route.run("id struct<a: double, b: string>, name string", ((1.0, "x"), "a"))
        route.run("id struct<b: string, a: int>, name string", (("x", 1), "b"))
        assert names(route) == ["b"]

    def test_arrays_and_maps(self, make) -> None:
        route = make(write=MERGE_ON_KEY, keys=key(columns=["id", "tags"]))
        route.run(
            "id array<double>, tags map<string, double>, name string", ([1.0], {"k": 2.0}, "a")
        )
        route.run("id array<int>, tags map<string, int>, name string", ([1], {"k": 2}, "b"))
        assert names(route) == ["b"]

    def test_only_the_key_differs_from_the_stored_values(self, make) -> None:
        route = make(write={"mode": "append"}, keys=key())
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (7, "b"))
        assert sorted((r["id"], r["name"]) for r in route.rows()) == [(1.0, "a"), (7.0, "b")]


class TestDeclaredTypes:
    """A ``type:`` in ``target.columns`` counts from the first load."""

    @pytest.mark.parametrize(
        "mapping", [{"type": "double"}, {"expr": "id", "type": "double"}], ids=["type", "own-name"]
    )
    def test_keys_come_from_the_declared_type(self, make, mapping) -> None:
        route = merging(make, target={"columns": {"id": mapping}})
        for kind, value, name in [("int", 1, "a"), ("int", 1, "b"), ("double", 1.0, "c")]:
            route.run(NAMED.format(kind), (value, name))
            assert names(route) == [name]

    def test_text_read_as_a_number(self, make) -> None:
        route = merging(make, target={"columns": {"id": {"type": "bigint"}}})
        route.run(NAMED.format("string"), ("01", "a"))
        route.run(NAMED.format("string"), ("1", "b"))
        assert names(route) == ["b"]

    def test_a_column_added_to_the_table_keeps_its_key(self, make) -> None:
        keys = {"surrogate_key": {"name": "sk", "columns": ["id"]}}
        route = make(write=MERGE_ON_KEY, keys=keys, target={"columns": {"id": {"type": "double"}}})
        route.spark.sql(f"CREATE TABLE delta.`{route.path}` (sk string, name string) USING delta")
        route.run(NAMED.format("int"), (1, "a"), drift={"columns": "add"})
        route.run(NAMED.format("double"), (1.0, "b"), drift={"columns": "add"})
        assert names(route) == ["b"]

    def test_a_renamed_input_uses_its_columns_type(self, make) -> None:
        columns = {"customer_id": {"expr": "id"}, "other": {"expr": "id"}, "id": {"discard": True}}
        route = merging(make, target={"columns": columns})
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (1, "b"))
        assert names(route) == ["b"]

    def test_a_cast_under_another_name_does_not_count(self, make) -> None:
        columns = {"day": {"expr": "id", "type": "date"}, "id": {"discard": True}}
        route = make(target={"columns": columns}, write={"mode": "append"}, keys=key())
        morning = dt.datetime(2024, 1, 2, 9)
        route.run(NAMED.format("timestamp"), (MIDNIGHT, "a"), (morning, "b"))
        assert len({row["sk"] for row in route.rows()}) == 2

    def test_a_default_does_not_change_the_key(self, make) -> None:
        plain = make("plain", write={"mode": "append"}, keys=key())
        columns = {"id": {"default": 7}}
        filled = make("filled", target={"columns": columns}, write={"mode": "append"}, keys=key())
        for route in (plain, filled):
            route.run(NAMED.format("int"), (None, "a"))
        assert plain.rows()[0]["sk"] == filled.rows()[0]["sk"]
        assert filled.rows()[0]["id"] == 7

    def test_explicit_mapping_counts_only_declared_columns(self, make) -> None:
        # The table has ``id`` as a double, and the mapping no longer sends it.
        target = {"mapping_mode": "explicit", "columns": {"sk": {}, "name": {}}}
        route = make(write={"mode": "append"}, keys=key())
        route.run(NAMED.format("double"), (1.0, "a"))
        route.target = target
        route.run(NAMED.format("int"), (1, "b"))
        assert len({row["sk"] for row in route.rows()}) == 2

    def test_a_table_created_from_the_warp(self, make) -> None:
        route = merging(make, target={"warp_init": True})
        route.warp = [
            {"name": "id", "type": "double"},
            {"name": "name", "type": "string"},
            {"name": "sk", "type": "string"},
        ]
        route.run(NAMED.format("int"), (1, "a"))
        route.run(NAMED.format("double"), (1.0, "b"))
        assert names(route) == ["b"]


def dimension(history: bool, groups: dict[str, Any] | None, **settings: Any) -> dict[str, Any]:
    block: dict[str, Any] = {
        "business_key": ["code"],
        "surrogate_key": {"name": "sk", "columns": ["id"], **settings},
        "track_history": history,
    }
    if groups is not None:
        block["change_detection"] = groups
    return {"dimension": block}


class TestDimensions:
    """Change detection and dimension keys."""

    COLUMNS = "code string, id {}, amount {}"

    @pytest.mark.parametrize("history", [False, True], ids=["type-1", "scd2"])
    @pytest.mark.parametrize("columns", [["amount"], "auto"], ids=["named", "auto"])
    def test_an_unchanged_value_in_another_type_changes_no_row(
        self, make, history, columns
    ) -> None:
        action = "version" if history else "overwrite"
        groups = {"changes": {"columns": columns, "on_change": action}}
        route = make(target=dimension(history, groups))
        route.run(self.COLUMNS.format("double", "double"), ("x", 1.0, 5.0))
        before = route.rows()
        route.run(self.COLUMNS.format("int", "int"), ("x", 1, 5))
        assert route.rows() == before
        route.run(self.COLUMNS.format("int", "int"), ("x", 1, 6))
        assert 6.0 in {row["amount"] for row in route.rows()}

    @pytest.mark.parametrize("history", [False, True], ids=["type-1", "scd2"])
    def test_a_new_member_gets_the_key_of_the_stored_type(self, make, history) -> None:
        route = make(target=dimension(history, None))
        route.run(self.COLUMNS.format("double", "double"), ("x", 1.0, 5.0))
        route.run(self.COLUMNS.format("int", "double"), ("y", 1, 5.0))
        rows = {row["code"]: row["sk"] for row in route.rows()}
        assert rows["x"] == rows["y"]


class TestWidening:
    """``drift.data_type: widen`` keeps its rules."""

    def test_an_integer_that_grows_keeps_its_key(self, make) -> None:
        route = merging(make)
        route.run(NAMED.format("int"), (1, "a"))
        path = f"delta.`{route.path}`"
        route.spark.sql(f"ALTER TABLE {path} SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
        route.run(NAMED.format("long"), (1, "b"), (2**40, "big"), drift={"data_type": "widen"})
        assert names(route) == ["b", "big"]


SETTLING = ["set_null", "quarantine", "discard_row"]


def keyed_rows(route: Route) -> dict[str, tuple[Any, Any]]:
    return {row["name"]: (row["id"], row["sk"]) for row in route.rows()}


class TestValuesThatDoNotFit:
    """A value the column can't hold never gets the key of a value it can."""

    @pytest.mark.parametrize("option", SETTLING)
    def test_a_value_that_fits_updates_its_row(self, make, option) -> None:
        route = merging(make)
        route.run(NAMED.format("int"), (1, "a"))
        route.run(NAMED.format("double"), (1.0, "b"), drift={"data_type": option})
        assert names(route) == ["b"]

    @pytest.mark.parametrize("ansi", ["true", "false"])
    @pytest.mark.parametrize(
        "settings",
        [{}, {"hash_encoding": "legacy"}, {"algorithm": "copy", "output": "string"}],
        ids=["canonical", "legacy", "copy-as-text"],
    )
    @pytest.mark.parametrize(
        ("stored", "fitting", "arriving", "unfit"),
        [
            ("int", [1, 2], "double", [1.5, 2.5]),
            ("float", [0.5], "double", [0.1, 0.2]),
            ("decimal(10,2)", [Decimal("1.50")], "string", ["1.5", "x"]),
        ],
        ids=["int", "float", "decimal"],
    )
    def test_unfit_values_have_keys_of_their_own(
        self, make, ansi, settings, stored, fitting, arriving, unfit
    ) -> None:
        route = make(write={"mode": "append"}, keys=key(**settings))
        rows = [(value, f"fits {value}") for value in fitting]
        route.spark.conf.set("spark.sql.ansi.enabled", ansi)
        try:
            route.run(NAMED.format(stored), *rows, (None, "null"))
            odd = [(value, f"unfit {value}") for value in unfit]
            route.run(NAMED.format(arriving), *odd, drift={"data_type": "set_null"})
            found = keyed_rows(route)
        finally:
            route.spark.conf.unset("spark.sql.ansi.enabled")
        assert all(found[name][0] is None for _, name in odd)
        assert len({sk for _, sk in found.values()}) == len(found)

    def test_unfit_parts_of_a_joined_key(self, make) -> None:
        keys = {
            "surrogate_key": {
                "name": "sk",
                "columns": ["id", "name"],
                "algorithm": "concat",
                "separator": "-",
            }
        }
        route = make(write={"mode": "append"}, keys=keys)
        route.run(NAMED.format("float"), (0.1, "a"))
        route.run(NAMED.format("double"), (0.1, "a"), drift={"data_type": "set_null"})
        assert len({row["sk"] for row in route.rows()}) == 2

    def test_a_copied_key_is_nulled_with_its_column(self, make) -> None:
        route = make(write={"mode": "append"}, keys=key(algorithm="copy"))
        route.run(NAMED.format("int"), (1, "a"))
        rows = ((1.5, "odd"), (2.0, "even"))
        route.run(NAMED.format("double"), *rows, drift={"data_type": "set_null"})
        assert keyed_rows(route) == {"a": (1, 1), "odd": (None, None), "even": (2, 2)}

    def test_a_merge_on_a_nulled_copy_stops(self, make) -> None:
        route = merging(make, algorithm="copy")
        route.run(NAMED.format("int"), (1, "a"))
        with pytest.raises(ExecutionError) as exc_info:
            route.run(NAMED.format("double"), (1.5, "b"), drift={"data_type": "set_null"})
        assert [d.code for d in exc_info.value.diagnostics] == ["E102"]
        assert names(route) == ["a"]

    @pytest.mark.parametrize("option", ["quarantine", "discard_row"])
    def test_a_copied_key_is_rejected_with_its_column(self, make, option) -> None:
        route = merging(make, algorithm="copy")
        route.run(NAMED.format("int"), (1, "a"))
        rows = ((1.5, "odd"), (1.0, "even"))
        result = route.run(NAMED.format("double"), *rows, drift={"data_type": option})
        assert keyed_rows(route) == {"even": (1, 1)}
        assert result.telemetry is not None
        found = [d for d in result.telemetry.diagnostics if d.code in ("E131", "E132")]
        assert len(found) == 1 and "1 row with" in found[0].message
        if option == "quarantine":
            assert quarantined(route.spark, route.store).count() == 1

    def test_a_copied_key_settles_when_columns_may_be_added(self, make) -> None:
        route = make(write={"mode": "append"}, keys=key(algorithm="copy"))
        route.run(NAMED.format("int"), (1, "a"))
        path = f"delta.`{route.path}`"
        route.spark.sql(f"ALTER TABLE {path} SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
        drift = {"data_type": "set_null", "columns": "add"}
        route.run(NAMED.format("double"), (1.5, "odd"), (2.0, "even"), drift=drift)
        assert keyed_rows(route) == {"a": (1, 1), "odd": (None, None), "even": (2, 2)}

    def test_a_change_hash_reads_the_null_that_is_stored(self, make) -> None:
        keys = {"change_detection": {"name": "changed", "columns": ["id"]}}
        route = make(write={"mode": "append"}, keys=keys)
        route.run(NAMED.format("int"), (None, "null"))
        route.run(NAMED.format("double"), (1.5, "odd"), drift={"data_type": "set_null"})
        assert len({row["changed"] for row in route.rows()}) == 1


DELETING: dict[str, Any] = {**CDC, "cdc": {**CDC["cdc"], "delete_value": "D"}}


class TestChangesThatDoNotFit:
    """A change feed matched on a generated key."""

    @staticmethod
    def _apply(route: Route, kind: str, option: str, *changes: tuple) -> Any:
        """Apply ``(id, name, operation, sequence)`` changes."""
        frame = route.spark.createDataFrame(
            list(changes), f"id {kind}, name string, op string, seq long"
        )
        writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        writer.save(str(route.root / "source"))
        thread = route.thread({"data_type": option})
        return execute_thread(route.spark, thread, quarantine_store=route.store)

    @pytest.mark.parametrize("algorithm", ["sha256", "copy"])
    def test_each_unfit_change_is_rejected_on_its_own(self, make, algorithm) -> None:
        route = make(write=MERGE_ON_KEY, load=DELETING, keys=key(algorithm=algorithm))
        self._apply(route, "int", "abort", (1, "a", "I", 1))
        changes: list[tuple] = [(1.5, "x", "U", 2), (2.5, "y", "U", 3), (1.0, "b", "U", 4)]
        if algorithm != "copy":
            changes.append((None, "null", "U", 5))
        result = self._apply(route, "double", "quarantine", *changes)
        assert names(route) == (["b"] if algorithm == "copy" else ["b", "null"])
        saved = quarantined(route.spark, route.store).collect()
        assert sorted(row["id"] for row in saved) == [1.5, 2.5]
        assert result.telemetry.rows_quarantined == 2

    @pytest.mark.parametrize("algorithm", ["sha256", "copy"])
    @pytest.mark.parametrize("option", ["quarantine", "discard_row"])
    def test_an_unfit_delete_is_rejected(self, make, option, algorithm) -> None:
        route = make(write=MERGE_ON_KEY, load=DELETING, keys=key(algorithm=algorithm))
        self._apply(route, "int", "abort", (1, "a", "I", 1), (2, "b", "I", 1))
        result = self._apply(route, "double", option, (1.5, "", "D", 2), (2.0, "", "D", 2))
        assert names(route) == ["a"]
        code = "E131" if option == "quarantine" else "E132"
        assert code in [d.code for d in result.telemetry.diagnostics]

    def test_an_unfit_delete_under_set_null_removes_nothing(self, make) -> None:
        route = make(write=MERGE_ON_KEY, load=DELETING, keys=key())
        self._apply(route, "int", "abort", (1, "a", "I", 1), (None, "null", "I", 1))
        self._apply(route, "double", "set_null", (1.5, "", "D", 2))
        assert names(route) == ["a", "null"]


def test_a_thread_without_keys_is_unchanged(spark: SparkSession, tmp_path: Path) -> None:
    route = Route(spark, tmp_path, "append")
    route.run("id long, name string", (1, "a"))
    thread: Thread = route.thread(None)
    execute_thread(spark, thread, quarantine_store=route.store)
    assert set(route.columns()) == {"id", "name"}
