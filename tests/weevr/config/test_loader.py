"""Tests for the shared config load (weevr.config.loader)."""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

import pytest

from documents import write_document, write_project
from weevr.config import load_config, load_resolved
from weevr.config.loader import resolve_source_paths
from weevr.config.validation import render_diagnostics
from weevr.errors import ConfigError, VariableResolutionError
from weevr.model import Thread, Weave


class TestResolveSourcePaths:
    """resolve_source_paths joins relative file-Source paths onto the project root."""

    def test_relative_path_resolved_with_local_root(self, tmp_path: Path) -> None:
        thread_dict: dict = {
            "sources": {"customers": {"type": "csv", "path": "data/customers.csv"}}
        }
        resolve_source_paths(thread_dict, tmp_path)
        assert thread_dict["sources"]["customers"]["path"] == str(tmp_path / "data/customers.csv")

    def test_relative_path_resolved_with_abfs_root(self) -> None:
        root = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/project.weevr"
        thread_dict: dict = {
            "sources": {"customers": {"type": "csv", "path": "data/customers.csv"}}
        }
        resolve_source_paths(thread_dict, root)
        assert thread_dict["sources"]["customers"]["path"] == f"{root}/data/customers.csv"

    def test_absolute_path_unchanged(self) -> None:
        thread_dict: dict = {
            "sources": {"main": {"type": "csv", "path": "/absolute/path/data.csv"}}
        }
        resolve_source_paths(thread_dict, Path("/project.weevr"))
        assert thread_dict["sources"]["main"]["path"] == "/absolute/path/data.csv"

    def test_uri_path_unchanged(self) -> None:
        uri = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/data.csv"
        thread_dict: dict = {"sources": {"main": {"type": "csv", "path": uri}}}
        resolve_source_paths(thread_dict, Path("/project.weevr"))
        assert thread_dict["sources"]["main"]["path"] == uri

    def test_delta_source_skipped(self) -> None:
        thread_dict: dict = {"sources": {"main": {"type": "delta", "alias": "raw.customers"}}}
        resolve_source_paths(thread_dict, Path("/project.weevr"))
        assert "path" not in thread_dict["sources"]["main"]

    def test_no_sources_is_noop(self) -> None:
        thread_dict: dict = {"name": "test"}
        resolve_source_paths(thread_dict, Path("/project.weevr"))
        assert thread_dict == {"name": "test"}

    def test_fabric_mount_path_kept_for_the_engine(self) -> None:
        # The engine resolves mount paths when it reads; the load doesn't strip them.
        root = Path("/lakehouse/default/Files/fabcon.weevr")
        thread_dict: dict = {
            "sources": {"customers": {"type": "csv", "path": "data/customers.csv"}}
        }
        resolve_source_paths(thread_dict, root)
        expected = "/lakehouse/default/Files/fabcon.weevr/data/customers.csv"
        assert thread_dict["sources"]["customers"]["path"] == expected

    def test_abfs_root_trailing_slash_normalized(self) -> None:
        root = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/project.weevr/"
        thread_dict: dict = {"sources": {"main": {"type": "json", "path": "data/events.json"}}}
        resolve_source_paths(thread_dict, root)
        expected = (
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/project.weevr/data/events.json"
        )
        assert thread_dict["sources"]["main"]["path"] == expected


class TestResolveLookupSourcePaths:
    """resolve_source_paths joins relative file paths on lookup sources too."""

    def test_relative_lookup_path_resolved(self, tmp_path: Path) -> None:
        config: dict = {
            "lookups": {"regions": {"source": {"type": "csv", "path": "ref/regions.csv"}}}
        }
        resolve_source_paths(config, tmp_path)
        assert config["lookups"]["regions"]["source"]["path"] == str(tmp_path / "ref/regions.csv")

    def test_sources_and_lookups_both_resolved(self, tmp_path: Path) -> None:
        config: dict = {
            "sources": {"orders": {"type": "csv", "path": "data/orders.csv"}},
            "lookups": {"regions": {"source": {"type": "csv", "path": "ref/regions.csv"}}},
        }
        resolve_source_paths(config, tmp_path)
        assert config["sources"]["orders"]["path"] == str(tmp_path / "data/orders.csv")
        assert config["lookups"]["regions"]["source"]["path"] == str(tmp_path / "ref/regions.csv")

    def test_fabric_mount_path_kept_for_the_engine(self) -> None:
        config: dict = {
            "lookups": {"regions": {"source": {"type": "csv", "path": "ref/regions.csv"}}}
        }
        resolve_source_paths(config, Path("/lakehouse/default/Files/fabcon.weevr"))
        expected = "/lakehouse/default/Files/fabcon.weevr/ref/regions.csv"
        assert config["lookups"]["regions"]["source"]["path"] == expected

    @pytest.mark.parametrize(
        "source",
        [
            {"type": "csv", "path": "/absolute/ref/regions.csv"},
            {"type": "csv", "path": "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/r.csv"},
            {"type": "delta", "connection": "ref_lh", "table": "regions"},
            {"type": "delta", "alias": "ref.regions"},
            {"lookup": "base_regions"},
        ],
        ids=["absolute", "uri", "connection", "alias", "lookup-ref"],
    )
    def test_non_relative_lookup_source_unchanged(self, source: dict) -> None:
        config: dict = {"lookups": {"regions": {"source": dict(source)}}}
        resolve_source_paths(config, Path("/project.weevr"))
        assert config["lookups"]["regions"]["source"] == source

    @pytest.mark.parametrize("lookup", [{}, {"source": None}, {"source": "ref.csv"}, "regions"])
    def test_malformed_lookup_skipped(self, lookup: object) -> None:
        config: dict = {"lookups": {"regions": lookup}}
        resolve_source_paths(config, Path("/project.weevr"))
        assert config == {"lookups": {"regions": lookup}}


class TestResolveColumnSetSourcePaths:
    """resolve_source_paths joins relative YAML column-set paths to the project root."""

    def test_relative_yaml_column_set_path_resolved(self, tmp_path: Path) -> None:
        config: dict = {
            "column_sets": {"names": {"source": {"type": "yaml", "path": "maps/names.yaml"}}}
        }
        resolve_source_paths(config, tmp_path)
        expected = str(tmp_path / "maps/names.yaml")
        assert config["column_sets"]["names"]["source"]["path"] == expected

    @pytest.mark.parametrize(
        "source",
        [
            {"type": "yaml", "path": "/absolute/maps/names.yaml"},
            {"type": "yaml", "path": "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/n.yaml"},
            {"type": "delta", "alias": "ref.names"},
            {"type": "delta", "connection": "ref_lh", "table": "names"},
        ],
        ids=["absolute", "uri", "delta-alias", "delta-connection"],
    )
    def test_other_column_set_sources_unchanged(self, source: dict) -> None:
        config: dict = {"column_sets": {"names": {"source": dict(source)}}}
        resolve_source_paths(config, Path("/project.weevr"))
        assert config["column_sets"]["names"]["source"] == source

    @pytest.mark.parametrize("column_set", [{}, {"source": None}, {"param": "p"}, "names"])
    def test_malformed_or_param_column_set_skipped(self, column_set: object) -> None:
        config: dict = {"column_sets": {"names": column_set}}
        resolve_source_paths(config, Path("/project.weevr"))
        assert config == {"column_sets": {"names": column_set}}

    def test_joined_at_loom_child_weave_and_child_thread(self, tmp_path: Path) -> None:
        """Each level that declares a YAML column set gets its path joined, child files too."""
        project = write_project(tmp_path / "cs.weevr")
        (project / "weaves").mkdir(parents=True)
        (project / "threads").mkdir()

        def _column_sets(path: str) -> str:
            return f"column_sets:\n  names:\n    source:\n      type: yaml\n      path: {path}\n"

        write_document(
            project / "nightly.loom",
            'config_version: "2.0"\nweaves:\n  - ref: weaves/sales.weave\n'
            + _column_sets("maps/loom.yaml"),
        )
        write_document(
            project / "weaves/sales.weave",
            'config_version: "2.0"\nthreads:\n  - ref: threads/orders.thread\n'
            + _column_sets("maps/weave.yaml"),
        )
        write_document(
            project / "threads/orders.thread",
            'config_version: "2.0"\n'
            "sources:\n  main:\n    type: delta\n    alias: raw.orders\n"
            "steps:\n  - rename:\n      column_set: names\n"
            "target:\n  alias: stg.orders\n" + _column_sets("maps/thread.yaml"),
        )

        loaded = load_resolved(project / "nightly.loom", project_root=project)

        def _path(model: object) -> str:
            return model.column_sets["names"].source.path  # type: ignore[attr-defined]

        assert _path(loaded.model) == str(project / "maps/loom.yaml")
        assert _path(loaded.resolved_weaves["sales"]) == str(project / "maps/weave.yaml")
        thread = loaded.resolved_threads["sales"]["orders"]
        assert _path(thread) == str(project / "maps/thread.yaml")


FIXTURE_PROJECT = Path(__file__).parent.parent / "fixtures" / "load_parity" / "parity.weevr"


@pytest.fixture
def project(tmp_path: Path) -> Path:
    """A copy of the parity fixture project."""
    target = tmp_path / "parity.weevr"
    shutil.copytree(FIXTURE_PROJECT, target)
    return target


class TestLoadResolvedShapes:
    """load_resolved returns typed children for each config kind."""

    def test_weave_threads_keyed_by_effective_name(self, project: Path) -> None:
        loaded = load_resolved(project / "weaves/sales.weave", project_root=project)
        threads = loaded.document.weave_threads()["sales"]
        assert list(threads) == ["stg_orders", "orders_east", "orders_west"]
        assert all(isinstance(t, Thread) for t in threads.values())
        assert threads["orders_east"].target.alias == "gold.orders_east"
        assert dict(loaded.document.weaves()) == {}
        assert [p.weave_name for p in loaded.execution_plan] == ["sales"]

    def test_loom_returns_every_weave_and_plan(self, project: Path) -> None:
        loaded = load_resolved(project / "nightly.loom", project_root=project)
        assert list(loaded.document.weaves()) == ["sales", "inline_ops"]
        assert all(isinstance(w, Weave) for w in loaded.document.weaves().values())
        assert list(loaded.document.weave_threads()) == ["sales", "inline_ops"]
        assert list(loaded.document.weave_threads()["inline_ops"]) == ["ops_audit", "ops_summary"]
        assert [p.weave_name for p in loaded.execution_plan] == ["sales", "inline_ops"]

    def test_thread_has_no_children(self, project: Path) -> None:
        loaded = load_resolved(project / "threads/stg_orders.thread", project_root=project)
        assert isinstance(loaded.model, Thread)
        assert dict(loaded.document.weave_threads()) == {}
        assert dict(loaded.document.weaves()) == {}
        assert loaded.execution_plan is None
        assert loaded.model.sources["orders"].path == str(project / "data" / "orders.csv")

    def test_project_root_defaults_to_file_directory(self, project: Path) -> None:
        loaded = load_resolved(project / "nightly.loom")
        assert loaded.model.qualified_key == "nightly.loom"
        assert list(loaded.document.weaves()) == ["sales", "inline_ops"]


class TestLoadResolvedWarnings:
    """Load warnings come back as data and are logged."""

    def test_warnings_returned_and_logged(
        self, project: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="weevr.config"):
            loaded = load_resolved(project / "weaves/sales.weave", project_root=project)
        assert isinstance(loaded.diagnostics, tuple)
        assert len(render_diagnostics(loaded.diagnostics)) == 1
        assert (
            "thread 'stg_orders' declares an execution block"
            in render_diagnostics(loaded.diagnostics)[0]
        )
        assert [r.message for r in caplog.records if r.name == "weevr.config"] == list(
            render_diagnostics(loaded.diagnostics)
        )


class TestLoadResolvedReadOnly:
    """The children mappings can't be mutated."""

    def test_document_children_are_read_only(self, project: Path) -> None:
        loaded = load_resolved(project / "nightly.loom")
        with pytest.raises(TypeError):
            loaded.document.children["x"] = loaded.document  # type: ignore[index]
        with pytest.raises(TypeError):
            loaded.document.children["sales"].children["x"] = loaded.document  # type: ignore[index]

    @pytest.mark.filterwarnings("ignore::DeprecationWarning")
    def test_deprecated_threads_outer_mapping_is_read_only(self, project: Path) -> None:
        loaded = load_resolved(project / "nightly.loom")
        with pytest.raises(TypeError):
            loaded.resolved_threads["x"] = {}  # type: ignore[index]

    @pytest.mark.filterwarnings("ignore::DeprecationWarning")
    def test_deprecated_threads_inner_mapping_is_read_only(self, project: Path) -> None:
        loaded = load_resolved(project / "nightly.loom")
        with pytest.raises(TypeError):
            loaded.resolved_threads["sales"]["x"] = None  # type: ignore[index]

    @pytest.mark.filterwarnings("ignore::DeprecationWarning")
    def test_deprecated_weaves_mapping_is_read_only(self, project: Path) -> None:
        loaded = load_resolved(project / "nightly.loom")
        with pytest.raises(TypeError):
            loaded.resolved_weaves["x"] = None  # type: ignore[index]


class TestLoadResolvedRejects:
    """load_resolved only takes typed thread, weave, and loom files."""

    def test_yaml_extension_rejected(self, tmp_path: Path) -> None:
        cfg = tmp_path / "x.yaml"
        write_document(cfg, 'config_version: "2.0"\nthreads:\n  - ref: t.thread\n', kind="weave")
        with pytest.raises(ConfigError, match=r"Expected \.thread, \.weave, or \.loom") as exc:
            load_resolved(cfg)
        assert exc.value.file_path == str(cfg)

    def test_name_stem_mismatch_rejected(self, tmp_path: Path) -> None:
        cfg = tmp_path / "t.thread"
        write_document(
            cfg,
            'config_version: "2.0"\nname: other\nsources:\n  d:\n    type: delta\n'
            "    alias: raw.x\ntarget:\n  alias: out\n",
        )
        with pytest.raises(ConfigError, match="does not match filename stem"):
            load_resolved(cfg)

    def test_fabric_reference_the_context_lacks_raises(self, tmp_path: Path) -> None:
        cfg = tmp_path / "t.thread"
        write_document(
            cfg,
            'config_version: "2.0"\nsources:\n  d:\n    type: delta\n'
            '    alias: "${fabric.workspace_id}"\ntarget:\n  alias: out\n',
        )
        with pytest.raises(VariableResolutionError, match="fabric.workspace_id"):
            load_resolved(cfg, fabric_context={})


_DUP_THREAD = """\
config_version: "2.0"
sources:
  data:
    type: delta
    alias: raw.{name}
target:
  alias: out.{name}
"""


class TestDuplicateWeaveNames:
    """Two weave entries in a loom with the same effective name fail the load."""

    @staticmethod
    def _project(tmp_path: Path, weaves: str) -> Path:
        project = write_project(tmp_path / "dup.weevr")
        for folder, thread in (("a", "x"), ("b", "y")):
            (project / folder).mkdir(parents=True)
            write_document(project / folder / f"{thread}.thread", _DUP_THREAD.format(name=thread))
            write_document(
                project / folder / "main.weave",
                f'config_version: "2.0"\nthreads:\n  - ref: {folder}/{thread}.thread\n',
            )
        write_document(project / "all.loom", f'config_version: "2.0"\nweaves:\n{weaves}')
        return project

    def test_same_stem_in_two_folders_rejected(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, "  - ref: a/main.weave\n  - ref: b/main.weave\n")
        with pytest.raises(ConfigError, match="Duplicate weave name 'main'") as exc:
            load_resolved(project / "all.loom", project_root=project)
        assert "a/main.weave" in str(exc.value)
        assert "b/main.weave" in str(exc.value)
        assert "name:" in str(exc.value)
        assert exc.value.file_path == str(project / "all.loom")

    def test_load_config_rejects_too(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, "  - ref: a/main.weave\n  - ref: b/main.weave\n")
        with pytest.raises(ConfigError, match="Duplicate weave name 'main'"):
            load_config(project / "all.loom", project_root=project)

    def test_same_file_twice_rejected(self, tmp_path: Path) -> None:
        project = self._project(tmp_path, "  - ref: a/main.weave\n  - ref: a/main.weave\n")
        with pytest.raises(ConfigError, match="Duplicate weave name 'main'"):
            load_resolved(project / "all.loom", project_root=project)

    def test_inline_weave_with_same_name_rejected(self, tmp_path: Path) -> None:
        project = self._project(
            tmp_path,
            "  - ref: a/main.weave\n"
            "  - name: main\n"
            '    config_version: "2.0"\n'
            "    threads:\n"
            "      - ref: b/y.thread\n",
        )
        with pytest.raises(ConfigError, match="'a/main.weave' and an inline weave"):
            load_resolved(project / "all.loom", project_root=project)

    def test_explicit_name_keeps_both(self, tmp_path: Path) -> None:
        project = self._project(
            tmp_path, "  - ref: a/main.weave\n    name: staging\n  - ref: b/main.weave\n"
        )
        loaded = load_resolved(project / "all.loom", project_root=project)
        assert {name: list(t) for name, t in loaded.document.weave_threads().items()} == {
            "staging": ["x"],
            "main": ["y"],
        }
        assert [(p.weave_name, p.threads) for p in loaded.execution_plan or []] == [
            ("staging", ["x"]),
            ("main", ["y"]),
        ]


_HIERARCHY_THREAD = """\
config_version: "2.0"
sources:
  data:
    type: delta
    alias: raw.orders
target:
  alias: out.orders
  audit_columns:
    _src_thread: "'${thread.name}'"
exports:
  - name: archive
    type: parquet
    path: /archive/${loom.name}/${weave.name}/${thread.name}/${run.timestamp}/
"""


class TestHierarchyVariablesLoad:
    """Execution-time hierarchy variables in exports and audit columns load intact."""

    PATH = "/archive/${loom.name}/${weave.name}/${thread.name}/${run.timestamp}/"

    def test_standalone_thread_loads(self, tmp_path: Path) -> None:
        cfg = tmp_path / "orders.thread"
        write_document(cfg, _HIERARCHY_THREAD)
        thread = load_config(cfg, project_root=tmp_path)
        assert isinstance(thread, Thread)
        assert thread.exports is not None
        assert thread.exports[0].path == self.PATH
        assert thread.target.audit_columns == {"_src_thread": "'${thread.name}'"}

    def test_weave_referenced_thread_loads(self, tmp_path: Path) -> None:
        write_document(tmp_path / "orders.thread", _HIERARCHY_THREAD)
        cfg = tmp_path / "daily.weave"
        write_document(cfg, 'config_version: "2.0"\nthreads:\n  - ref: orders.thread\n')
        loaded = load_resolved(cfg, project_root=tmp_path)
        assert isinstance(loaded.model, Weave)
        thread = loaded.document.weave_threads()["daily"]["orders"]
        assert thread.exports is not None
        assert thread.exports[0].path == self.PATH


class TestResolvedChildren:
    """Resolution hands children to the cascade and hydration as typed nodes."""

    @staticmethod
    def _write(root: Path, files: dict[str, str]) -> None:
        for name, text in files.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            write_document(path, text)

    _TEMPLATE = (
        'config_version: "2.0"\n'
        "params:\n  table: {name: table, type: string, required: true}\n"
        'sources:\n  s: {type: delta, alias: "raw.${param.table}"}\n'
        'target: {alias: "out.${param.table}"}\n'
    )

    def test_children_keep_their_authored_dicts(self, tmp_path: Path) -> None:
        from weevr.config.loader import resolve_config
        from weevr.config.sources import LocalSource

        self._write(
            tmp_path,
            {
                "t.thread": self._TEMPLATE,
                "w.weave": (
                    'config_version: "2.0"\n'
                    "params: {schema: {name: schema, type: string, default: gold}}\n"
                    "threads:\n"
                    "  - ref: t.thread\n    as: a\n    params: {table: A}\n"
                    '  - name: inline\n    config_version: "2.0"\n'
                    "    sources: {s: {type: delta, alias: raw.x}}\n"
                    '    target: {alias: "${param.schema}.inline"}\n'
                ),
            },
        )
        resolved = resolve_config(LocalSource(tmp_path / "w.weave"))
        by_file, inline = resolved.children

        assert by_file.authored is not None
        assert by_file.authored["target"]["alias"] == "out.${param.table}"
        assert by_file.data["target"]["alias"] == "out.A"
        assert by_file.source_path == str(tmp_path / "t.thread")

        assert inline.authored is not None
        assert inline.authored["target"]["alias"] == "${param.schema}.inline"
        assert inline.data["target"]["alias"] == "gold.inline"
        assert inline.source_path is None

    def test_threads_of_an_inline_weave_keep_their_authored_dicts(self, tmp_path: Path) -> None:
        from weevr.config.loader import resolve_config
        from weevr.config.sources import LocalSource

        self._write(
            tmp_path,
            {
                "l.loom": (
                    'config_version: "2.0"\n'
                    "weaves:\n"
                    '  - name: w\n    config_version: "2.0"\n'
                    "    params: {schema: {name: schema, type: string, default: gold}}\n"
                    "    threads:\n"
                    '      - name: t\n        config_version: "2.0"\n'
                    "        sources: {s: {type: delta, alias: raw.x}}\n"
                    '        target: {alias: "${param.schema}.t"}\n'
                ),
            },
        )
        resolved = resolve_config(LocalSource(tmp_path / "l.loom"))
        (weave,) = resolved.children
        (thread,) = weave.children
        assert weave.source_path is None
        assert thread.authored is not None
        assert thread.authored["target"]["alias"] == "${param.schema}.t"
        assert thread.data["target"]["alias"] == "gold.t"

    def test_a_standalone_thread_keeps_its_authored_dict(self, tmp_path: Path) -> None:
        from weevr.config.loader import resolve_config
        from weevr.config.sources import LocalSource

        self._write(tmp_path, {"t.thread": self._TEMPLATE})
        resolved = resolve_config(LocalSource(tmp_path / "t.thread"), runtime_params={"table": "B"})
        assert resolved.children == []
        assert resolved.authored is not None
        assert resolved.authored["target"]["alias"] == "out.${param.table}"
        assert resolved.data["target"]["alias"] == "out.B"

    def test_no_child_dict_carries_underscore_keys(self, tmp_path: Path) -> None:
        from weevr.config.loader import resolve_config
        from weevr.config.sources import LocalSource

        root = Path(__file__).parents[1] / "fixtures" / "load_parity" / "forms.weevr"
        project = tmp_path / "forms.weevr"
        shutil.copytree(root, project)
        resolved = resolve_config(LocalSource(project / "forms.loom"))

        def walk(children: list) -> list[dict]:
            return [d for c in children for d in [c.data, *walk(c.children)]]

        for data in [resolved.data, *walk(resolved.children)]:
            assert [key for key in data if key.startswith("_")] == []


_ENVELOPE_THREAD = """\
kind: {kind}
config_version: "2.0"
sources:
  d:
    type: delta
    alias: raw.x
target:
  alias: out
"""


class TestEnvelope:
    """A document's declared ``kind`` decides its type; extensions are convention."""

    def test_v2_thread_loads(self, tmp_path: Path) -> None:
        cfg = tmp_path / "t.thread"
        cfg.write_text(_ENVELOPE_THREAD.format(kind="thread"))
        thread = load_config(cfg)
        assert isinstance(thread, Thread)
        assert thread.kind == "thread"
        assert thread.config_version == "2.0"

    def test_declared_kind_beats_structure(self, tmp_path: Path) -> None:
        cfg = tmp_path / "p.yaml"
        cfg.write_text('kind: params\nconfig_version: "2.0"\ntarget: x\n')
        assert isinstance(load_config(cfg), dict)

    def test_yaml_with_kind_thread_loads_as_thread(self, tmp_path: Path) -> None:
        cfg = tmp_path / "t.yaml"
        cfg.write_text(_ENVELOPE_THREAD.format(kind="thread"))
        assert isinstance(load_config(cfg), Thread)

    def test_kind_extension_mismatch(self, tmp_path: Path) -> None:
        cfg = tmp_path / "t.thread"
        cfg.write_text(_ENVELOPE_THREAD.format(kind="weave"))
        with pytest.raises(ConfigError) as exc_info:
            load_config(cfg)
        codes = [(d.code, d.file) for d in exc_info.value.diagnostics]
        assert codes == [("C207", str(cfg))]

    def test_unknown_kind(self, tmp_path: Path) -> None:
        cfg = tmp_path / "t.thread"
        cfg.write_text(_ENVELOPE_THREAD.format(kind="pipeline"))
        with pytest.raises(ConfigError) as exc_info:
            load_config(cfg)
        assert [d.code for d in exc_info.value.diagnostics] == ["C204"]

    def test_referenced_child_mismatch(self, tmp_path: Path) -> None:
        (tmp_path / "t.thread").write_text(_ENVELOPE_THREAD.format(kind="loom"))
        weave = tmp_path / "w.weave"
        weave.write_text('kind: weave\nconfig_version: "2.0"\nthreads:\n  - ref: t.thread\n')
        with pytest.raises(ConfigError) as exc_info:
            load_config(weave)
        codes = [(d.code, d.file) for d in exc_info.value.diagnostics]
        assert codes == [("C207", str(tmp_path / "t.thread"))]
