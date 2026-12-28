"""Keys and change hashes come from the types the target stores, through ``execute_thread``.

One value gives one key whatever type it arrives in, as long as its target column holds it.
"""

from __future__ import annotations

import datetime as dt
import hashlib
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quarantine_store import quarantined
from weevr.diagnostics import Diagnostic
from weevr.engine.executor import execute_thread
from weevr.errors import ExecutionError, SchemaDriftError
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
        columns = {"customer_id": {"expr": "id"}, "id": {"discard": True}}
        route = merging(make, target={"columns": columns})
        route.run(NAMED.format("double"), (1.0, "a"))
        route.run(NAMED.format("int"), (1, "b"))
        assert names(route) == ["b"]

    @pytest.mark.parametrize(
        ("first", "second", "text"), [("double", "bigint", b"3:1.0"), ("bigint", "double", b"1:1")]
    )
    def test_the_first_of_two_renames_counts(self, make, first, second, text) -> None:
        columns = {"one": {"expr": "id"}, "two": {"expr": "id"}, "id": {"discard": True}}
        route = merging(make, target={"columns": columns})
        route.spark.sql(
            f"CREATE TABLE delta.`{route.path}` "
            f"(one {first}, two {second}, name string, sk string) USING delta"
        )
        route.run(NAMED.format("int"), (1, "a"))
        assert route.rows()[0]["sk"] == hashlib.sha256(text).hexdigest()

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

    @pytest.mark.parametrize("encoding", ["canonical", "legacy"])
    def test_a_default_that_changes_the_type_counts_from_the_first_load(
        self, make, encoding
    ) -> None:
        route = merging(make, target={"columns": {"id": {"default": 0.0}}}, hash_encoding=encoding)
        for kind, value, name in [("int", 1, "a"), ("int", 1, "b"), ("double", 1.0, "c")]:
            route.run(NAMED.format(kind), (value, name))
            assert names(route) == [name]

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
        before = route.spark.conf.get("spark.sql.ansi.enabled") or "false"
        route.spark.conf.set("spark.sql.ansi.enabled", ansi)
        try:
            route.run(NAMED.format(stored), *rows, (None, "null"))
            odd = [(value, f"unfit {value}") for value in unfit]
            route.run(NAMED.format(arriving), *odd, drift={"data_type": "set_null"})
            found = keyed_rows(route)
        finally:
            # Unsetting it would leave Spark's own default, which is on, for later tests.
            route.spark.conf.set("spark.sql.ansi.enabled", before)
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

    def test_a_match_key_named_in_another_case(self, make) -> None:
        write = {"mode": "merge", "match_keys": ["SK"]}
        route = make(write=write, load=DELETING, keys=key())
        self._apply(route, "int", "abort", (1, "a", "I", 1))
        result = self._apply(route, "double", "discard_row", (1.5, "", "D", 2))
        assert "E132" in [d.code for d in result.telemetry.diagnostics]

    def test_an_unfit_delete_under_set_null_removes_nothing(self, make) -> None:
        route = make(write=MERGE_ON_KEY, load=DELETING, keys=key())
        self._apply(route, "int", "abort", (1, "a", "I", 1), (None, "null", "I", 1))
        self._apply(route, "double", "set_null", (1.5, "", "D", 2))
        assert names(route) == ["a", "null"]


def rekeyed(route: Route, columns: str, *rows: tuple, stored: str = "double") -> int:
    """Load ``rows``, then give ``id`` another type while its keys stay; return the version.

    This is the table a release that made keys from the arriving type left behind.
    """
    route.run(columns, *rows)
    path = route.path
    frame = route.spark.read.format("delta").load(path)
    writer = frame.withColumn("id", F.col("id").cast(stored)).write.format("delta")
    writer.mode("overwrite").option("overwriteSchema", "true").save(path)
    return route.version()


def stopped(route: Route, columns: str, *rows: tuple, **settings: Any) -> Diagnostic:
    """Run a batch that must stop with ``E136``, writing nothing."""
    version = route.version()
    with pytest.raises(ExecutionError) as exc_info:
        route.run(columns, *rows, **settings)
    (found,) = exc_info.value.diagnostics
    assert found.code == "E136"
    assert route.version() == version
    return found


OVERWRITE = "write.mode: overwrite"
INT, DOUBLE = NAMED.format("int"), NAMED.format("double")
DIM_COLUMNS = "code string, id {}, amount int"


class TestStoredKeysOfAnotherType:
    """A table whose keys came from the arriving type stops before the write."""

    @pytest.mark.parametrize("mode", ["merge", "append"])
    @pytest.mark.parametrize(
        "settings",
        [{}, {"hash_encoding": "legacy"}, {"algorithm": "copy", "output": "string"}],
        ids=["canonical", "legacy", "copy-as-text"],
    )
    def test_standard_writes(self, make, mode, settings) -> None:
        write = MERGE_ON_KEY if mode == "merge" else {"mode": "append"}
        route = make(write=write, keys=key(**settings))
        rekeyed(route, INT, (1, "a"))
        found = stopped(route, INT, (1, "b"))
        for text in ("'sk'", "id", "int", "double", OVERWRITE, "discard: true"):
            assert text in found.message
        assert found.message.index("discard: true") < found.message.index(OVERWRITE)

    @pytest.mark.parametrize("history", [False, True], ids=["type-1", "scd2"])
    def test_dimensions(self, make, history) -> None:
        route = make(target=dimension(history, None))
        rekeyed(route, DIM_COLUMNS.format("int"), ("x", 1, 5))
        found = stopped(route, DIM_COLUMNS.format("int"), ("x", 1, 6))
        assert OVERWRITE not in found.message

    @pytest.mark.parametrize("columns", ["discard", "add", "abort"])
    def test_change_feeds(self, make, columns) -> None:
        route = make(write=MERGE_ON_KEY, load=CDC, keys=key())
        rekeyed(route, INT, (1, "a"))
        found = stopped(route, INT, (1, "b"), drift={"columns": columns})
        assert OVERWRITE not in found.message
        assert ("set drift.columns: discard" in found.message) == (columns == "abort")

    def test_an_incremental_load_is_not_offered_a_rebuild(self, make) -> None:
        load = {
            "mode": "incremental_watermark",
            "watermark_column": "id",
            "watermark_type": "long",
        }
        route = make(write={"mode": "append"}, keys=key(), load=load)
        # Not a change feed, so its batches have no operation column.
        route.name = "keyed"
        ROUTES["keyed"] = ROUTES.pop("cdc")
        try:
            rekeyed(route, INT, (1, "a"))
            found = stopped(route, INT, (5, "b"))
        finally:
            ROUTES["cdc"] = ROUTES.pop("keyed")
        assert OVERWRITE not in found.message

    def test_values_settled_one_by_one(self, make) -> None:
        # Keys of an ``int`` column made from a double, as ``set_null`` once did.
        route = merging(make)
        rekeyed(route, DOUBLE, (1.0, "a"), stored="int")
        stopped(route, DOUBLE, (1.0, "b"), drift={"data_type": "set_null"})

    def test_a_declared_type(self, make) -> None:
        route = merging(make)
        rekeyed(route, INT, (1, "a"))
        route.target = {"columns": {"id": {"type": "double"}}}
        stopped(route, INT, (1, "b"))

    @pytest.mark.parametrize(
        ("arriving", "first", "again", "declared"),
        [
            ("timestamp", dt.datetime(2024, 1, 2, 9), dt.datetime(2024, 1, 2, 9), "date"),
            ("string", "01", "1", "bigint"),
        ],
        ids=["time-of-day", "leading-zero"],
    )
    def test_a_declared_type_that_loses_detail(
        self, make, arriving, first, again, declared
    ) -> None:
        route = merging(make)
        rekeyed(route, NAMED.format(arriving), (first, "a"), stored=declared)
        route.target = {"columns": {"id": {"type": declared}}}
        found = stopped(route, NAMED.format(arriving), (again, "b"))
        assert "neither" in found.message

    @pytest.mark.parametrize("algorithm", ["sha256", "concat"])
    def test_a_declared_type_that_cuts_a_decimals_scale(self, make, algorithm) -> None:
        settings: dict[str, Any] = {"algorithm": algorithm}
        if algorithm == "concat":
            settings |= {"columns": ["id", "id"], "separator": "-"}
        wide, narrow = NAMED.format("decimal(10,4)"), "decimal(10,2)"
        route = merging(make, **settings)
        rekeyed(route, wide, (Decimal("1.2345"), "a"), stored=narrow)
        route.target = {"columns": {"id": {"type": narrow}}}
        found = stopped(route, wide, (Decimal("1.2345"), "b"))
        assert "neither" in found.message

    def test_a_declared_type_that_loses_detail_under_a_wider_default(self, make) -> None:
        # The default makes the column a double again, after the cast has rounded the value.
        route = merging(make)
        route.run(DOUBLE, (1.234, "a"))
        path = route.path
        frame = route.spark.read.format("delta").load(path)
        writer = frame.withColumn("id", F.lit(1.23)).write.format("delta")
        writer.mode("overwrite").save(path)
        route.target = {"columns": {"id": {"type": "decimal(10,2)", "default": 0.0}}}
        found = stopped(route, DOUBLE, (1.234, "b"))
        assert "neither" in found.message

    @pytest.mark.parametrize("option", ["set_null", "quarantine", "discard_row"])
    def test_text_the_stored_value_cannot_give_back(self, make, option) -> None:
        route = merging(make)
        rekeyed(route, NAMED.format("string"), ("01", "a"), stored="bigint")
        found = stopped(route, NAMED.format("string"), ("1", "b"), drift={"data_type": option})
        assert "neither" in found.message

    @pytest.mark.parametrize(
        "settings",
        [{"hash_encoding": "legacy"}, {"algorithm": "copy", "output": "string"}],
        ids=["legacy", "copy-as-text"],
    )
    def test_decimals_whose_exact_text_differs(self, make, settings) -> None:
        route = merging(make, **settings)
        rekeyed(
            route, NAMED.format("decimal(10,2)"), (Decimal("1.50"), "a"), stored="decimal(12,3)"
        )
        stopped(route, NAMED.format("decimal(10,2)"), (Decimal("1.50"), "b"))

    def test_a_struct(self, make) -> None:
        route = merging(make)
        rekeyed(route, "id struct<a: int>, name string", ((1,), "a"), stored="struct<a: double>")
        stopped(route, "id struct<a: int>, name string", ((1,), "b"))


class TestKeepingTheStoredKeys:
    """The way out that every thread can take: a key column of the old type."""

    STEP = [{"derive": {"columns": {"id_key": "cast(id as int)"}}}]
    COLUMNS = {"id_key": {"discard": True}}

    def _keep(self, route: Route, blocks: dict[str, Any]) -> None:
        ROUTES[route.name] = {**ROUTES[route.name], "steps": self.STEP, **blocks}

    def test_merge(self, make) -> None:
        route = merging(make)
        rekeyed(route, INT, (1, "a"))
        self._keep(route, {"keys": key(columns=["id_key"])})
        route.target = {"columns": self.COLUMNS}
        route.run(INT, (1, "b"))
        assert names(route) == ["b"]
        route.run(DOUBLE, (1.0, "c"))
        assert names(route) == ["c"]
        assert route.columns() == {"id", "name", "sk"}

    @pytest.mark.parametrize("history", [False, True], ids=["type-1", "scd2"])
    def test_dimensions(self, make, history) -> None:
        route = make(target=dimension(history, None))
        rekeyed(route, DIM_COLUMNS.format("int"), ("x", 1, 5))
        stored = {row["sk"] for row in route.rows()}
        self._keep(route, {})
        kept = dimension(history, None, columns=["id_key"])
        route.target = {**kept, "columns": self.COLUMNS}
        route.run(DIM_COLUMNS.format("int"), ("x", 1, 5), ("y", 1, 5))
        route.run(DIM_COLUMNS.format("double"), ("z", 1.0, 5))
        assert {row["sk"] for row in route.rows()} == stored
        assert len({row["code"] for row in route.rows()}) == 3

    @pytest.mark.parametrize("columns", ["discard", "add"])
    def test_change_feeds(self, make, columns) -> None:
        route = make(write=MERGE_ON_KEY, load=CDC, keys=key())
        rekeyed(route, INT, (1, "a"))
        self._keep(route, {"keys": key(columns=["id_key"])})
        for batch, value, name in [(INT, 1, "b"), (DOUBLE, 1.0, "c")]:
            route.run(batch, (value, name), drift={"columns": columns})
            assert names(route) == [name]
        assert ("id_key" in route.columns()) == (columns == "add")


class TestTablesThatLoad:
    """What isn't a reason to stop."""

    def test_rows_that_say_nothing_are_left_out(self, make) -> None:
        # A seed whose key is the arriving type's, which would stop the thread.
        given = hashlib.sha256(b"1:5").hexdigest()
        seed = {"on": "first_write", "rows": [{"id": 5, "name": "seed", "sk": given}]}
        route = make(write={"mode": "append"}, keys=key(), target={"seed": seed})
        rekeyed(route, INT, (None, "null"))
        route.run(INT, (1, "b"))
        assert names(route) == ["b", "null", "seed"]

    def test_rows_with_the_mappings_default(self, make) -> None:
        # Their key is the null's, so neither type gives it.
        route = make(write={"mode": "append"}, keys=key())
        route.target = {"columns": {"id": {"type": "date", "default": dt.date(1900, 1, 1)}}}
        route.run(NAMED.format("timestamp"), (None, "null"))
        route.run(NAMED.format("timestamp"), (MIDNIGHT, "a"))
        assert names(route) == ["a", "null"]

    def test_system_members(self, make) -> None:
        block = dimension(False, None, algorithm="xxhash64")["dimension"]
        block["seed_system_members"] = True
        columns = {"id": {"type": "bigint"}}
        route = make(target={"dimension": block, "columns": columns})
        route.run(DIM_COLUMNS.format("string"), ("x", None, 5))
        route.run(DIM_COLUMNS.format("string"), ("y", "2", 5))
        assert {"x", "y"} <= {row["code"] for row in route.rows()}

    def test_a_table_without_the_key_column_yet(self, make) -> None:
        route = make(write={"mode": "append"}, keys=key())
        route.spark.sql(f"CREATE TABLE delta.`{route.path}` (id double, name string) USING delta")
        route.spark.sql(f"INSERT INTO delta.`{route.path}` VALUES (1.0, 'a')")
        route.run(INT, (1, "b"), drift={"columns": "add"})
        assert names(route) == ["a", "b"]

    def test_a_dimension_without_its_surrogate_column_yet(self, make) -> None:
        block = dimension(False, None)["dimension"]
        block["additional_keys"] = {"other": {"columns": ["id"]}}
        route = make(target={"dimension": block})
        route.run(DIM_COLUMNS.format("double"), ("x", 1.0, 5))
        frame = route.spark.read.format("delta").load(route.path).drop("sk")
        writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        writer.save(route.path)
        route.run(DIM_COLUMNS.format("int"), ("y", 2, 6), drift={"columns": "add"})
        assert len(route.rows()) == 2

    def test_a_map_whose_keys_become_one(self, make) -> None:
        route = make(write={"mode": "append"}, keys=key())
        columns = "id map<{}, string>, name string"
        route.run(columns.format("double"), ({1.2: "x", 1.4: "y"}, "a"))
        route.run(columns.format("int"), ({1: "x"}, "b"))
        assert names(route) == ["a", "b"]

    def test_text_that_reads_the_same_as_the_stored_value(self, make) -> None:
        route = merging(make)
        rekeyed(route, NAMED.format("string"), ("1", "a"), stored="bigint")
        route.run(NAMED.format("string"), ("1", "b"), drift={"data_type": "set_null"})
        assert names(route) == ["b"]

    def test_change_hashes_are_not_checked(self, make) -> None:
        keys = {"change_detection": {"name": "changed", "columns": ["id"]}}
        route = make(write={"mode": "append"}, keys=keys)
        rekeyed(route, INT, (1, "a"))
        route.run(INT, (1, "b"))
        assert len({row["changed"] for row in route.rows()}) == 2

    def test_a_type_that_stops_the_thread_anyway(self, make) -> None:
        route = merging(make)
        rekeyed(route, DOUBLE, (1.0, "a"), stored="int")
        with pytest.raises(SchemaDriftError) as exc_info:
            route.run(DOUBLE, (1.0, "b"))
        assert [d.code for d in exc_info.value.diagnostics] == ["E127"]

    def test_restoring_the_table_gives_the_rows_of_one_run(self, make) -> None:
        groups = {"changes": {"columns": ["id"], "on_change": "version"}}
        route = make(target=dimension(True, groups, columns=["code"]))
        columns = DIM_COLUMNS.format("int")
        version = rekeyed(route, columns, ("x", 1, 5))

        def versions() -> list[tuple]:
            return sorted((r["code"], r["id"], r["_is_current"]) for r in route.rows())

        route.run(columns, ("x", 1, 5))
        once = versions()
        assert len(once) == 2  # The hash changed once, though the value didn't.
        route.spark.sql(f"RESTORE TABLE delta.`{route.path}` TO VERSION AS OF {version}")
        route.run(columns, ("x", 1, 5))
        assert versions() == once
        route.run(columns, ("x", 1, 5))
        assert versions() == once


class TestCheckCost:
    """The check reads the table only when the keys could have come from another type."""

    @staticmethod
    def _actions(route: Route, counter: dict[str, int], columns: str, row: tuple, **kw) -> int:
        start = counter["total"]
        route.run(columns, row, **kw)
        return counter["total"] - start

    def _extra(self, route: Route, counter, columns: str, row: tuple, **kw) -> int:
        """Actions of a run beyond those of the same run with the table's types."""
        usual = self._actions(route, counter, DOUBLE, (8.0, "usual"))
        return self._actions(route, counter, columns, row, **kw) - usual

    def test_one_action_per_key_that_needs_it(self, make, spark_action_counter) -> None:
        keys = {**key(), "additional_keys": {"other": {"columns": ["id"]}}}
        route = make(write={"mode": "append"}, keys=keys)
        route.run(DOUBLE, (1.0, "a"))
        assert self._extra(route, spark_action_counter, INT, (2, "b")) == 2

    @pytest.mark.parametrize(
        ("settings", "write"),
        [({}, {"mode": "overwrite"}), ({"algorithm": "copy"}, {"mode": "append"})],
        ids=["overwrite", "copied"],
    )
    def test_none_when_no_key_is_at_risk(self, make, spark_action_counter, settings, write) -> None:
        route = make(write=write, keys=key(**settings))
        route.run(DOUBLE, (1.0, "a"))
        assert self._extra(route, spark_action_counter, INT, (2, "b")) == 0

    @pytest.mark.parametrize(
        ("stored", "value", "arriving", "again"),
        [("bigint", 1, "int", 2), ("decimal(12,3)", Decimal(1), "decimal(10,2)", Decimal(2))],
        ids=["integers", "decimals"],
    )
    def test_none_when_both_types_read_the_same(
        self, make, spark_action_counter, stored, value, arriving, again
    ) -> None:
        route = make(write={"mode": "append"}, keys=key())
        route.run(NAMED.format(stored), (value, "a"))
        usual = self._actions(route, spark_action_counter, NAMED.format(stored), (value, "b"))
        found = self._actions(route, spark_action_counter, NAMED.format(arriving), (again, "c"))
        assert found == usual

    @pytest.mark.parametrize(
        ("arriving", "declared"),
        [("bigint", "decimal(18,2)"), ("decimal(10,2)", "decimal(10,4)")],
        ids=["integer", "more-places"],
    )
    def test_none_when_a_declared_decimal_rounds_nothing(
        self, make, spark_action_counter, arriving, declared
    ) -> None:
        route = make(write={"mode": "append"}, keys=key())
        route.target = {"columns": {"id": {"type": declared}}}
        whole = int if arriving == "bigint" else Decimal
        route.run(NAMED.format(declared), (Decimal(1), "a"))
        usual = self._actions(
            route, spark_action_counter, NAMED.format(declared), (Decimal(1), "b")
        )
        found = self._actions(route, spark_action_counter, NAMED.format(arriving), (whole(2), "c"))
        assert found == usual

    def test_none_when_no_column_stores_the_input(self, make, spark_action_counter) -> None:
        route = make(write={"mode": "append"}, keys=key())
        route.target = {"columns": {"id": {"discard": True}}}
        route.run(DOUBLE, (1.0, "a"))
        assert self._extra(route, spark_action_counter, INT, (2, "b")) == 0


def test_a_thread_without_keys_is_unchanged(spark: SparkSession, tmp_path: Path) -> None:
    route = Route(spark, tmp_path, "append")
    route.run("id long, name string", (1, "a"))
    thread: Thread = route.thread(None)
    execute_thread(spark, thread, quarantine_store=route.store)
    assert set(route.columns()) == {"id", "name"}
