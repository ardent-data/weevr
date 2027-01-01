"""The code registry: every code weevr reports, and the factory that builds diagnostics.

Codes are one category letter and three digits, grouped in blocks:

- ``C0xx`` file read and YAML parse; ``C1xx`` schema shape; ``C2xx`` envelope,
  config kind and ``config_version``; ``C3xx`` references and entry forms;
  ``C4xx`` cross-field rules.
- ``P1xx`` variables and parameters.
- ``R1xx`` registries (lookups, column sets); ``R2xx`` connections.
- ``D1xx`` DAG and plan.
- ``S1xx`` source and target existence; ``S2xx`` Delta storage.
- ``E1xx`` execution.
- ``Q1xx`` quality gates; ``Q2xx`` validation rules.

A code never changes meaning and is never reused. A code that is no longer
emitted is marked deprecated, then moved to :data:`RETIRED_CODES`.
"""

from __future__ import annotations

import re
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from weevr.diagnostics.record import Category, Diagnostic, Severity

DOCS_BASE_URL = "https://ardent-data.github.io/weevr/latest/reference/diagnostics/"
"""The published code list; each code's entry is at ``#<code in lowercase>``."""

_CODE = re.compile(r"^[A-Z]\d{3}$")


class Stability(StrEnum):
    """Whether a code may still change."""

    STABLE = "stable"
    EXPERIMENTAL = "experimental"
    DEPRECATED = "deprecated"


@dataclass(frozen=True)
class RegistryEntry:
    """One registered code.

    Attributes:
        code: The code (``C101``).
        name: Kebab-case label; may be sharpened in a minor release.
        category: Config, data, or platform.
        severity: Default severity of diagnostics with this code.
        summary: One line saying what the code means.
        stability: Stable, experimental, or deprecated.
        removed_in: The version a deprecated code stops being emitted in.
    """

    code: str
    name: str
    category: Category
    severity: Severity
    summary: str
    stability: Stability = Stability.STABLE
    removed_in: str | None = None

    @property
    def docs_anchor(self) -> str:
        """The code's anchor in the published code list."""
        return self.code.lower()

    @property
    def docs_url(self) -> str:
        """The code's entry in the published code list."""
        return f"{DOCS_BASE_URL}#{self.docs_anchor}"


def _config(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A config-category entry with error severity."""
    return RegistryEntry(code, name, Category.CONFIG, Severity.ERROR, summary, **kwargs)


def _config_warning(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A config-category entry with warning severity."""
    return RegistryEntry(code, name, Category.CONFIG, Severity.WARNING, summary, **kwargs)


def _config_info(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A config-category entry with info severity."""
    return RegistryEntry(code, name, Category.CONFIG, Severity.INFO, summary, **kwargs)


def _platform(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A platform-category entry with error severity."""
    return RegistryEntry(code, name, Category.PLATFORM, Severity.ERROR, summary, **kwargs)


def _platform_warning(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A platform-category entry with warning severity."""
    return RegistryEntry(code, name, Category.PLATFORM, Severity.WARNING, summary, **kwargs)


def _platform_info(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A platform-category entry with info severity."""
    return RegistryEntry(code, name, Category.PLATFORM, Severity.INFO, summary, **kwargs)


def _data(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A data-category entry with error severity."""
    return RegistryEntry(code, name, Category.DATA, Severity.ERROR, summary, **kwargs)


def _data_warning(code: str, name: str, summary: str, **kwargs: Any) -> RegistryEntry:
    """A data-category entry with warning severity."""
    return RegistryEntry(code, name, Category.DATA, Severity.WARNING, summary, **kwargs)


_ENTRIES: tuple[RegistryEntry, ...] = (
    # C0xx — reading and parsing a config file
    _config("C001", "config-file-not-found", "The config file does not exist."),
    _config("C002", "config-file-unreadable", "The config file exists but could not be read."),
    _config("C003", "config-file-not-utf8", "The config file is not valid UTF-8 text."),
    _config("C004", "empty-config", "The config file is empty or holds only null."),
    _config("C005", "yaml-syntax-error", "The config file is not valid YAML."),
    _config("C006", "config-not-a-mapping", "The top level of the config is not a mapping."),
    _config(
        "C007",
        "unsupported-extension",
        "The file extension is not one weevr loads (.thread, .weave, .loom, .warp, .yaml, .yml).",
    ),
    _config(
        "C008",
        "item-definition-invalid",
        "A Fabric item definition part is malformed: no path, payload or payload type, a "
        "payload type other than InlineBase64, a payload that is not base64, or a path that "
        "is absolute, escapes the item, or repeats.",
    ),
    # C1xx — schema shape
    _config(
        "C100",
        "schema-violation",
        "The config does not match the schema, in a way no more specific code covers.",
    ),
    _config("C101", "missing-field", "A required key is missing."),
    _config(
        "C102",
        "wrong-type",
        "A value has the wrong type: one code for every type (string, number, boolean, "
        "list, mapping), and for a value no member of a union accepts.",
    ),
    _config(
        "C103",
        "invalid-value",
        "A value is not allowed: not one of the allowed values, or not in the required form.",
    ),
    _config("C104", "unknown-step-type", "A pipeline or hook step names no known step type."),
    _config("C105", "value-out-of-range", "A value breaks a length, range or pattern limit."),
    _config(
        "C110",
        "unknown-key",
        "A key the block does not define.",
        stability=Stability.EXPERIMENTAL,
    ),
    _config(
        "C111",
        "removed-key",
        "A key this version no longer reads; the hint says why it was removed.",
    ),
    _config(
        "C112",
        "renamed-key",
        "A key this version reads under a new name; expected names the new key.",
    ),
    # C2xx — envelope, config kind and config_version
    _config("C201", "missing-config-version", "The config has no config_version."),
    _config(
        "C202",
        "invalid-config-version",
        "config_version is not a 'major.minor' string of integers.",
    ),
    _config(
        "C203",
        "unsupported-config-version",
        "config_version names a major version this release does not read. A 1.x version "
        "is a v1 document; the hint names the weevr-cli migrate command.",
    ),
    _config(
        "C204",
        "unknown-config-kind",
        "The config's kind is not one weevr knows.",
    ),
    # C205–C209 — envelope and project root (config/loader.py, config/project.py, config/root.py)
    _config(
        "C205",
        "name-mismatch",
        "The declared name does not match the file name without its extension.",
    ),
    _config(
        "C206",
        "missing-kind",
        "The document declares no kind. The hint names the weevr-cli migrate command.",
    ),
    _config(
        "C207",
        "kind-extension-mismatch",
        "The declared kind disagrees with the file's typed extension; expected names the kind.",
    ),
    _config(
        "C208",
        "engine-version-unsatisfied",
        "The installed weevr is outside the project's requires_weevr specifier, or its "
        "version cannot be determined (no package metadata); the message names the cause.",
    ),
    _config(
        "C209",
        "project-root-not-found",
        "The Context's project directory holds no weevr.yaml; expected lists every location "
        "probed.",
    ),
    # C210– — project document (config/project.py)
    _config(
        "C210",
        "reserved-project-block",
        "weevr.yaml declares a project-scope variables block, which is reserved and not "
        "yet supported.",
    ),
    # C3xx — references and entry forms (config/resolver.py, macros.py, warp.py)
    _config(
        "C301",
        "reference-not-found",
        "A ref names a file that does not exist, or a named weave has no file or inline body.",
    ),
    _config("C302", "circular-reference", "A ref leads back to a file already being loaded."),
    _config(
        "C303",
        "reference-outside-project",
        "A ref or weave name resolves to a path outside the project root.",
    ),
    _config("C304", "invalid-reference", "A ref is not a path string."),
    _config("C305", "missing-entry-name", "An inline weave or thread entry has no name."),
    _config(
        "C306",
        "duplicate-entry-name",
        "Two thread entries in a weave have the same effective name.",
    ),
    _config(
        "C307",
        "missing-entry-alias",
        "A thread ref appears more than once in a weave without 'as' aliases.",
    ),
    _config(
        "C308",
        "invalid-foreach",
        "A foreach block is missing a required part or has a part of the wrong shape.",
    ),
    _config(
        "C309",
        "foreach-not-supported",
        "A foreach block appears where steps are not expanded (inside a 'with' sub-pipeline).",
    ),
    _config("C310", "warp-not-found", "A named warp file is not in any searched location."),
    _config(
        "C311",
        "absolute-path-reference",
        "A reference is an absolute path or URI where a path relative to the project belongs.",
    ),
    _config(
        "C312",
        "unsupported-reference-scheme",
        "A reference names a scheme (scheme://) where a project-relative path belongs.",
    ),
    _config(
        "C313",
        "name-only-entry",
        "A weave or thread entry gives a name but carries neither ref: nor an inline body.",
    ),
    _config(
        "C314",
        "relative-data-path-in-memory",
        "A source, lookup source or column set gives a relative file path in a project loaded "
        "from memory, which has no folder to resolve it against.",
    ),
    _config_warning(
        "C315",
        "orphan-warp",
        "A .warp file in the project matches no thread's target and is named by no warp: entry.",
    ),
    _config(
        "C316",
        "remote-source-needs-engine",
        "A remote config URI was given where only the core package is used to read it.",
    ),
    # C350–C359 — loom entries
    _config(
        "C350",
        "duplicate-weave-name",
        "Two weave entries in a loom resolve to the same name.",
    ),
    # C4xx — cross-field rules
    _config(
        "C400",
        "invalid-config",
        "A config rule was broken, in a way no more specific code covers.",
    ),
    # C401–C439 — rule families shared by every block, then pipeline step rules
    _config(
        "C401", "empty-collection", "A list, mapping or pattern that must have content is empty."
    ),
    _config(
        "C402",
        "conflicting-options",
        "Two or more options that exclude each other are set together.",
    ),
    _config(
        "C403",
        "missing-required-option",
        "An option required by the block's kind, mode or other options is not set.",
    ),
    _config(
        "C404",
        "option-not-applicable",
        "An option is set that the block's kind or mode does not use.",
    ),
    _config("C405", "values-must-differ", "Two options must hold different values but are equal."),
    _config(
        "C406",
        "value-out-of-order",
        "A range's start comes after its end, or equals it where the rule needs a strict order.",
    ),
    _config(
        "C407",
        "invalid-variant-path",
        "A `variant_extract` path isn't one Spark takes: `$`, then `.name`, `['name']`, "
        '`["name"]` or `[0]` for each level.',
    ),
    # C440–C479 — other model rules (model/*.py)
    _config(
        "C440",
        "column-in-several-groups",
        "A column is listed in more than one group where each column may belong to only one.",
    ),
    _config(
        "C441",
        "incremental-dedup-order",
        "A deduplication on an incremental read does not keep the latest row by the watermark.",
    ),
    _config(
        "C442",
        "name-collision",
        "A name or alias collides with another name in the same scope.",
    ),
    _config(
        "C443",
        "forward-reference",
        "A name is used before it is declared.",
    ),
    _config(
        "C444",
        "duplicate-column",
        "A column name is declared more than once.",
    ),
    _config(
        "C445",
        "undeclared-column-reference",
        "A key or reference names a column that is not declared.",
    ),
    _config(
        "C446",
        "key-column-count",
        "A generated key has the wrong number of input columns for its strategy: copy takes "
        "exactly one, concat at least two.",
    ),
    _config(
        "C447",
        "key-strategy-placement",
        "A generated key uses a strategy its declaration site does not allow: none is only for "
        "a dimension surrogate_key.",
    ),
    # C480–C499 — load-time cross-field checks (config/validation.py)
    _config(
        "C480",
        "cdc-requires-merge",
        "A thread in cdc load mode does not write with mode 'merge'.",
    ),
    _config(
        "C481",
        "cdc-requires-watermark-column",
        "A cdc mapping with update or delete values has no load.watermark_column to order "
        "same-key changes.",
    ),
    _config(
        "C482",
        "incremental-watermark-overwrite",
        "A thread in incremental_watermark load mode would overwrite its target with each "
        "incremental slice.",
    ),
    _config_warning(
        "C483",
        "incremental-parameter-without-param",
        "A thread in incremental_parameter load mode references no ${param.*} variable in "
        "its steps or sources.",
    ),
    _config_warning(
        "C484",
        "watermark-inclusive-append",
        "An inclusive watermark with write mode 'append' can duplicate rows on re-reads.",
    ),
    _config(
        "C485",
        "dimension-derived-write-field",
        "A thread with a dimension target sets a write field the engine derives itself.",
    ),
    _config(
        "C486",
        "dimension-write-mode",
        "A thread with a dimension target sets write.mode, but dimension targets always merge.",
    ),
    _config(
        "C487",
        "dimension-keys-field",
        "A thread with a dimension target sets a keys field that belongs in the dimension block.",
    ),
    _config(
        "C488",
        "merge-delete-partial-load",
        "A thread sets write.on_no_match_source to hard_delete or soft_delete but does not "
        "load in full, so each run would remove every target row outside its batch.",
    ),
    _config_warning(
        "C490",
        "scope-defaults-execution-ignored",
        "A loom or weave declares defaults.execution, which thread-scoped execution does "
        "not apply.",
    ),
    _config_warning(
        "C491",
        "thread-execution-ignored",
        "A thread declares an execution block, which is not applied at thread scope.",
    ),
    _config_warning(
        "C492",
        "weave-trace-ineffective",
        "A weave sets telemetry spans: true under a loom whose effective spans setting is false.",
    ),
    _config(
        "C493",
        "auto-warp-read-only-source",
        "A thread sets warp_mode: auto in a project loaded from a source the engine can't "
        "write to (remote or in memory).",
    ),
    _config_warning(
        "C494",
        "telemetry-setting-ignored",
        "A thread or weave below the run's root declares a telemetry setting that only a "
        "wider scope applies: a thread's level, spans, redact, user_identity, spark_conf, "
        "spark_conf_dump, defaults or step_rows, a weave's redact, user_identity, spark_conf, "
        "spark_conf_dump, defaults or step_rows under a loom, or sinks on either: a run "
        "builds its sinks from its root config only.",
    ),
    _config_warning(
        "C495",
        "variant-in-warp",
        "A warp declares a variant column. In Fabric, Direct Lake can't load a table with one, and "
        "the SQL analytics endpoint leaves the column out. "
        "`target.allow_variant: true` says that this is intended. The columns are in `expected`.",
    ),
    # P101–P149 — variables and parameters (config/resolver.py)
    _config(
        "P101",
        "missing-required-parameter",
        "A required parameter has no runtime value and no default.",
    ),
    _config(
        "P102",
        "parameter-type-mismatch",
        "A parameter value is not of the type its declaration names.",
    ),
    _config(
        "P103",
        "invalid-parameter-format",
        "A date or timestamp parameter is not in the expected ISO format.",
    ),
    _config(
        "P110",
        "unresolved-variable",
        "A ${...} variable has no value and no default.",
    ),
    _config(
        "P111",
        "bare-variable-reference",
        "A ${...} reference names no namespace: ${x} instead of ${param.x}.",
    ),
    _config(
        "P112",
        "unknown-variable-namespace",
        "A ${...} reference starts with an unknown namespace, or names an unknown key "
        "of a thread, weave, loom or fabric namespace.",
    ),
    _config_warning(
        "P113",
        "fabric-reference-deferred",
        "A ${fabric.x} reference is left unresolved because the load has no Fabric "
        "context: a core loader given no fabric_context. An error under strict_params.",
    ),
    _config_warning(
        "P120",
        "undeclared-parameter",
        "A ${param.x} reference is bound, but no params: declaration in its scope chain "
        "covers it. An error under strict_params.",
    ),
    _config_warning(
        "P121",
        "unused-supplied-parameter",
        "A runtime parameter is supplied that nothing in the loaded tree declares or "
        "references. An error under strict_params.",
    ),
    _config_warning(
        "P122",
        "pin-ignored-by-upstream-asset",
        "A weave or thread entry pins a parameter that a registry asset declared above "
        "the entry reads; the asset resolved in its own scope, so the pin does not "
        "retarget it. Never an error, even under strict_params.",
    ),
    _config_warning(
        "P123",
        "unconsumed-pin",
        "A weave or thread entry pins a parameter that nothing beneath the entry reads "
        "or declares.",
    ),
    # R101–R119 — lookup and column-set definitions (model/*.py)
    _config(
        "R101",
        "lookup-key-values-overlap",
        "A lookup's key and value columns overlap.",
    ),
    # R120–R139 — lookup and column-set references checked at load
    _config(
        "R120",
        "undefined-resolve-lookup",
        "A resolve step names a lookup that no visible scope defines.",
    ),
    _config_warning(
        "R121",
        "undefined-resolve-lookup-ignored",
        "A resolve step with on_failure: warn names a lookup that no visible scope defines.",
    ),
    _config(
        "R122",
        "undefined-source-lookup",
        "A lookup-bound source names a lookup that no visible scope defines.",
    ),
    _config_warning(
        "R123",
        "source-lookup-outside-thread",
        "A thread loaded on its own has a lookup-bound source whose lookup it does not define.",
    ),
    _config(
        "R124",
        "undefined-column-set",
        "A rename step names a column set that no visible scope defines.",
    ),
    _config_warning(
        "R125",
        "column-set-outside-thread",
        "A thread loaded on its own has a rename step whose column set it does not define.",
    ),
    # R140–R149 — audit templates (config/audit_templates.py)
    _config(
        "R140",
        "unknown-audit-template",
        "An audit template name is neither user-defined nor a built-in preset.",
    ),
    _config_warning(
        "R150",
        "chained-thread-repeats-audit-columns",
        "A thread reads another thread's target and would add the audit columns "
        "that target already carries.",
    ),
    # R2xx — connections
    _config(
        "R201", "undefined-connection", "A source or target names a connection no scope declares."
    ),
    _config_warning(
        "R202",
        "connection-outside-thread",
        "A thread loaded on its own names a connection that neither it nor the project declares.",
    ),
    _config(
        "R203",
        "unseeded-default-connection",
        "The default connection is used with no attached lakehouse, no Context workspace "
        "and lakehouse, and no declaration named default.",
    ),
    _config_info(
        "R205",
        "session-seeded-connection",
        "A reference uses the default connection, which validate can't check without an "
        "attached lakehouse.",
    ),
    _config_warning(
        "R206",
        "fuse-path-write",
        "A target or export path is a /lakehouse/ mount path; it writes to the session's "
        "mounted lakehouse, which weevr 1.x could not do.",
    ),
    _config(
        "R207",
        "mixed-name-and-guid",
        "A connection's workspace and lakehouse mix a name and a GUID; OneLake needs both as "
        "names or both as GUIDs.",
    ),
    # D1xx — plan and dependencies
    _config(
        "D100",
        "plan-failed",
        "A weave's plan could not be built, in a way no more specific code covers.",
    ),
    _config(
        "D101",
        "circular-dependency",
        "The threads of a weave depend on each other in a cycle.",
    ),
    _config(
        "D102",
        "conflicting-target-writers",
        "Several threads write one target without being ordered or condition-gated.",
    ),
    _config(
        "D103",
        "undefined-dependency",
        "A thread declares a dependency on a thread the weave does not define.",
    ),
    _config("D104", "weave-not-found", "A loom lists a weave the loaded config does not hold."),
    # S1xx — source existence
    # S101–S119 — sources checked in validate mode (context.py)
    _platform("S101", "source-not-found", "A source does not exist at its resolved location."),
    _platform(
        "S102",
        "source-probe-failed",
        "A source's existence could not be checked, because probing its location failed.",
    ),
    # S2xx — Delta storage
    _platform_warning(
        "S201",
        "run-store-foreign-project",
        "The project's own Run Store schema already holds another project's execution history.",
    ),
    _platform_warning(
        "S202",
        "storage-mismatch",
        "An existing table doesn't have a setting `target.storage` declares; the message gives "
        "the statement that changes it.",
    ),
    _platform_info(
        "S203",
        "storage-reconciled",
        "An existing table was altered to match a `target.storage` setting (`reconcile: true`).",
    ),
    _platform_warning(
        "S204",
        "storage-state-unreadable",
        "An existing table's settings couldn't be read, so `target.storage` wasn't compared "
        "with them.",
    ),
    _platform_warning(
        "S205",
        "widening-unavailable",
        "`drift.data_type: widen` is set, but type widening is off on the existing table, so a "
        "wider type stops the thread.",
    ),
    # E1xx — execution
    _platform(
        "E101",
        "duplicate-batch-keys",
        "A merge batch has duplicate business keys or match keys.",
    ),
    _platform("E102", "null-batch-keys", "A merge batch or CDC window has rows with a null key."),
    _platform(
        "E103",
        "execution-failed",
        "An uncoded exception failed a thread or the run; the exception class is in `expected`.",
    ),
    _platform(
        "E104", "fact-fk-column-missing", "A fact foreign-key column is absent from the output."
    ),
    # E110 and E111 are raised by the condition-probe and assertion error paths.
    _platform_warning(
        "E110", "condition-probe-failed", "A condition builtin could not read its table."
    ),
    _platform_warning("E111", "assertion-errored", "An assertion could not be evaluated."),
    _platform_warning(
        "E112", "capture-failed", "A sample, row count or step-stats capture failed."
    ),
    _platform_warning("E113", "observation-harvest-timeout", "An observation read timed out."),
    _platform_warning(
        "E114", "fact-sentinel-missing", "A fact foreign-key column holds no sentinel values."
    ),
    # E115–E118 are run-level: raised by Context, held by the result or the tree's root.
    _platform_warning(
        "E115", "no-threads-matched", "The `tags` or `threads` filter matched no thread."
    ),
    _platform_warning(
        "E116",
        "orphan-warps-skipped",
        "The unused-warp check was skipped for a remote project.",
    ),
    _platform_warning(
        "E117",
        "preview-thread-skipped",
        "Preview skipped a thread that reads a table this run has not written yet.",
    ),
    _platform(
        "E118",
        "preview-thread-failed",
        "Preview failed for a thread; the run's status is partial or failure.",
    ),
    _platform_warning(
        "E119",
        "rows-written-unknown",
        "A successful write's row count could not be attributed, so it is reported as unknown.",
    ),
    # E120–E123 belong to the telemetry sinks and output.
    _platform_warning(
        "E120",
        "sink-failed",
        "A telemetry sink raised; the run went on, and the sink kept receiving records.",
    ),
    _platform_warning(
        "E121",
        "sink-fallback",
        "The log4j sink found no driver JVM (as under Spark Connect) and wrote to standard "
        "output instead.",
    ),
    _platform_warning(
        "E122",
        "run-files-skipped",
        "Run files were not written: the project has no Run Store and the sink names no path.",
    ),
    _platform_warning(
        "E123",
        "redaction-disabled",
        "Telemetry redaction was turned off; secret values may appear in telemetry output.",
    ),
    _platform_warning(
        "E124",
        "advisory-check-failed",
        "A post-write advisory check could not run; the exception class is in `expected`.",
    ),
    _platform(
        "E125",
        "key-input-column-missing",
        "A column a key needs (a business key, or a generated key's input or existing column), "
        "or that a change-detection group names, is absent from the output; or `previous_columns` "
        "tracks a column that neither the output nor the table has. The missing columns are in "
        "`expected`.",
    ),
    _platform_warning(
        "E126",
        "unmapped-values",
        "A map step with `on_unmapped: warn` met values its mapping doesn't list; they were kept.",
    ),
    # E127–E133 — drift between the output and the target table (`target.drift`)
    _platform(
        "E127",
        "drift-aborted",
        "The output doesn't match the target table and `target.drift` says to stop, or rows to "
        "quarantine have a column of their own named `__reasons`; no rows were written.",
    ),
    _platform_warning(
        "E128",
        "drift-columns-discarded",
        "Output columns the target table doesn't have were left out of the load.",
    ),
    _platform_warning(
        "E129",
        "drift-columns-missing",
        "Target columns the output lacks were written as null, or, with an update rule, kept in "
        "the rows a merge updated.",
    ),
    _platform_warning(
        "E130",
        "drift-values-nulled",
        "Values that don't fit their target column's type were written as null.",
    ),
    _platform_warning(
        "E131",
        "drift-rows-quarantined",
        "Rows with values that don't fit their target column's type were quarantined.",
    ),
    _platform_warning(
        "E132",
        "drift-rows-discarded",
        "Rows with values that don't fit their target column's type were left out of the load.",
    ),
    _platform_info(
        "E133",
        "drift-table-changed",
        "The target table's columns were changed to match the output: added, or widened.",
    ),
    # E134–E135 — rejected rows on their way to the Run Store
    _platform(
        "E134",
        "quarantine-without-run-store",
        "The thread has rows to quarantine and no Run Store to keep them in; none of its rows "
        "were written.",
    ),
    _platform(
        "E135",
        "quarantine-write-failed",
        "Quarantined rows, or their line in the Run Store's `quarantine` table, couldn't be "
        "written; none of the thread's rows were written to the target.",
    ),
    # E136 — generated keys and the types they are made from
    _platform(
        "E136",
        "stored-keys-of-another-type",
        "The target's stored keys were made from another type than its columns have, so stored "
        "rows would no longer match; no rows were written to the target.",
    ),
    # E137 — values a cast can't take (`on_error: abort`)
    _platform(
        "E137",
        "cast-failed",
        "Values can't be cast to the type a cast step or a target column mapping gives them, and "
        "its `on_error` is `abort`; none of the thread's rows were written. The column is in "
        "`expected`.",
    ),
    # E138 — values from the config that don't fit their column
    _platform(
        "E138",
        "setting-does-not-fit-column",
        "A fill value, a pivot value, a CDC operation value or a warp column's default can't be "
        "cast to its column's type; none of the thread's rows were written. The column is in "
        "`expected`.",
    ),
    # E139 — documents and values a variant_extract step can't read (`on_error: abort`)
    _platform(
        "E139",
        "extraction-failed",
        "A `variant_extract` step met text that isn't valid JSON, or a value that doesn't fit its "
        "field's type, and `on_error` is `abort`; none of the thread's rows were written. The "
        "source column or the field is in `expected`.",
    ),
    # E140-E141 — steps whose columns don't suit them
    _platform(
        "E140",
        "step-input-type",
        "A step reads a column of a type it can't work on, such as an `explode` of text; nothing "
        "was written. The column is in `expected`.",
    ),
    _platform(
        "E141",
        "step-output-exists",
        "A step would make a column whose name another column already has; nothing was written. "
        "The names are in `expected`.",
    ),
    # E142 — variant columns in a target
    _platform_warning(
        "E142",
        "variant-in-target",
        "A thread writes a variant column. In Fabric, Direct Lake can't load a table with one, and "
        "the SQL analytics endpoint leaves the column out. "
        "`target.allow_variant: true` says that this is intended. The columns are in `expected`.",
    ),
    # E143 — the first variant column of an existing table
    _platform(
        "E143",
        "variant-upgrade-blocked",
        "A thread would add the first variant column to an existing table. In Fabric, Direct Lake "
        "models on the table would stop refreshing and keep their old rows. Set "
        "`target.allow_variant: true` to allow it. The columns are in `expected`.",
    ),
    # E144–E147 — merges that update rows by rule (`write.update_when`, `write.update_rules`)
    _platform(
        "E144",
        "update-rule-column-missing",
        "`write.update_rules` names a column that neither the output nor the target table has, so "
        "the rule would do nothing; nothing was written. The columns are in `expected`.",
    ),
    _platform(
        "E145",
        "update-rule-needs-order",
        "A `max` or `min` rule of `write.update_rules` is on a column whose type has no order, "
        "such as a map or a variant; nothing was written. The columns are in `expected`.",
    ),
    _platform(
        "E146",
        "change-hash-not-stored",
        "`write.update_when` is `hash_differs`, and the target table has no column for the "
        "change-detection hash, so there is nothing to compare; nothing was written. Add the "
        "column to the table, or use `columns_differ`. The column is in `expected`.",
    ),
    _platform(
        "E147",
        "change-hash-input-not-stored",
        "An update rule covers a column of the change-detection hash, so the hash is made from the "
        "stored row, and the target doesn't store another column of the hash; nothing was "
        "written. The columns are in `expected`.",
    ),
    # E148–E151 — writes limited to a part of the target (`write.scope`)
    _platform(
        "E148",
        "row-outside-write-scope",
        "The batch has rows that don't meet `write.scope.where`, or for which it is null; nothing "
        "was written. Make the source filter and the scope agree.",
    ),
    _platform(
        "E149",
        "write-scope-not-usable",
        "`write.scope` can't be applied: it names a column that the output or the target table "
        "lacks, or `where` isn't a true-or-false condition on the target's own columns (no "
        "subquery, no table prefix); nothing was written.",
    ),
    _platform(
        "E150",
        "write-scope-column-type",
        "`write.scope.columns` has a column whose type can't be a scope, such as a double or a "
        "struct, or whose values don't fit the type the target stores; nothing was written. The "
        "columns are in `expected`.",
    ),
    _platform(
        "E151",
        "write-scope-too-many-values",
        "The batch has more combinations of `write.scope.columns` values than a scope may have; "
        "nothing was written. Use fewer or coarser columns, or `where`.",
    ),
    # Q1xx — quality gates; each carries its gate's severity unless the gate stopped the run
    _data(
        "Q101",
        "quality-gate-failed",
        "A quality gate's check did not hold. An error when the gate stopped its loom, weave "
        "or thread; otherwise at the gate's `severity`.",
    ),
    _data(
        "Q102",
        "quality-gate-unevaluable",
        "A quality gate's check could not be evaluated. An error when the gate stopped its loom, "
        "weave or thread; otherwise at the gate's `severity`.",
    ),
    # Q2xx — validation rules
    _data(
        "Q201",
        "validation-rule-unevaluable",
        "A validation rule that quarantines or aborts cannot be evaluated by Spark.",
    ),
    _data_warning(
        "Q202",
        "validation-rule-unapplied",
        "A validation rule with `on_failure: warn` cannot be evaluated by Spark, so it was not "
        "applied.",
    ),
)

RETIRED_CODES: frozenset[str] = frozenset()
"""Codes no longer in use. They are never registered again."""


def build_registry(
    entries: Iterable[RegistryEntry], retired: frozenset[str]
) -> Mapping[str, RegistryEntry]:
    """Index entries by code, enforcing the registry's invariants.

    Args:
        entries: The registered codes.
        retired: Codes that may never be registered again.

    Returns:
        A read-only mapping of code to entry, in registration order.

    Raises:
        ValueError: If a code is malformed, a code or name repeats, or a
            retired code is registered.
    """
    by_code: dict[str, RegistryEntry] = {}
    names: set[str] = set()
    for entry in entries:
        if not _CODE.match(entry.code):
            raise ValueError(f"Malformed diagnostic code '{entry.code}'")
        if entry.code in retired:
            raise ValueError(f"Diagnostic code '{entry.code}' is retired and cannot be reused")
        if entry.code in by_code:
            raise ValueError(f"Diagnostic code '{entry.code}' is registered twice")
        if entry.name in names:
            raise ValueError(f"Diagnostic name '{entry.name}' is registered twice")
        by_code[entry.code] = entry
        names.add(entry.name)
    return MappingProxyType(by_code)


REGISTRY: Mapping[str, RegistryEntry] = build_registry(_ENTRIES, RETIRED_CODES)
"""Every registered code, by code."""


_usage: Counter[tuple[str, str]] | None = None


@contextmanager
def track_usage() -> Iterator[Counter[tuple[str, str]]]:
    """Count the diagnostics built inside the block, by code and emitting module.

    Tests use it to prove a module emits a specific code rather than a
    generic one. The emitting module is the factory's caller unless the
    caller passes ``origin``.

    Yields:
        A counter keyed by ``(code, module name)``; it fills as the block runs.
    """
    global _usage
    previous = _usage
    counter: Counter[tuple[str, str]] = Counter()
    _usage = counter
    try:
        yield counter
    finally:
        _usage = previous


def diagnostic(
    code: str,
    message: str,
    *,
    severity: Severity | None = None,
    file: str | None = None,
    pointer: str | None = None,
    line: int | None = None,
    column: int | None = None,
    resolved_path: str | None = None,
    location_fallback: bool = False,
    node: str | None = None,
    step_index: int | None = None,
    step_type: str | None = None,
    expected: Sequence[Any] | None = None,
    hint: str | None = None,
    origin: str | None = None,
) -> Diagnostic:
    """Build a diagnostic for a registered code.

    Name, category, default severity and docs URL come from the registry.

    Args:
        code: A registered code.
        message: Human-readable description.
        severity: Overrides the code's default severity.
        file: The authored file.
        pointer: JSON pointer into ``file``'s document.
        line: 1-based line in ``file``.
        column: 1-based column in ``file``.
        resolved_path: JSON pointer into the resolved document.
        location_fallback: ``file``/``pointer`` name the receiving config,
            not the declaring one.
        node: Loom/weave/thread path.
        step_index: Pipeline step index.
        step_type: Pipeline step type.
        expected: Allowed keys or values.
        hint: What to change.
        origin: Module to credit in :func:`track_usage`; defaults to the caller.

    Returns:
        The diagnostic.

    Raises:
        ValueError: If ``code`` is not registered.
    """
    entry = REGISTRY.get(code)
    if entry is None:
        raise ValueError(f"Diagnostic code '{code}' is not registered")
    if _usage is not None:
        module = origin or sys._getframe(1).f_globals.get("__name__", "?")
        _usage[(code, module)] += 1
    return Diagnostic(
        code=code,
        name=entry.name,
        severity=severity or entry.severity,
        category=entry.category,
        message=message,
        file=file,
        pointer=pointer,
        line=line,
        column=column,
        resolved_path=resolved_path,
        location_fallback=location_fallback,
        node=node,
        step_index=step_index,
        step_type=step_type,
        expected=tuple(str(value) for value in expected) if expected is not None else None,
        hint=hint,
        docs_url=entry.docs_url,
    )
