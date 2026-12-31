"""How each family turns a spec configuration into a thread and a model step.

A ``Family`` is what the sequence runner needs to know about one kind of write: the
thread's blocks, the model's step, the target's columns, and the columns the engine
manages (checked for stability, not compared by value).
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from pyspark.sql.types import StructType

import assurance.write_path.changes as changes_
import assurance.write_path.lanes as lanes_
from assurance.covering import Config
from assurance.write_path.model import (
    CREATED_BY,
    IS_CURRENT,
    UPDATED_BY,
    VALID_FROM,
    VALID_TO,
    CdcOptions,
    DimensionOptions,
    Group,
    MergeOptions,
    Rows,
    UpdateOptions,
    cdc,
    merge,
    scd2,
    type_1,
)
from assurance.write_path.specs import CDC_MIRROR_EXEMPT

NO_UPDATE_OPTIONS = UpdateOptions()

# (target, batch, divergences, run number) -> target
Step = Callable[[Rows | None, Sequence[Mapping[str, Any]], Collection[str], int], Rows]


# (lanes, seed) -> each run's batch; (lane index, batches) -> the history measured
Batches = Callable[[Sequence[lanes_.Lane], str], list[list[lanes_.Row]]]
Measure = Callable[[int, Sequence[Sequence[Mapping[str, Any]]]], tuple[str, ...]]


@dataclass(frozen=True)
class Family:
    """One kind of write, bound to one configuration.

    ``append`` writes each batch onto the source (a change log) instead of replacing it;
    ``mirror_exempt`` turns on the upstream mirror and names the steps it leaves out.
    """

    name: str
    blocks: dict[str, Any]
    step: Step
    columns: dict[str, str]
    schema: StructType
    batches: Batches
    measured: Measure
    surrogate_key: str | None = None
    hashes: tuple[str, ...] = ()
    versioned: bool = False
    append: bool = False
    mirror_exempt: tuple[str, ...] | None = None
    match_keys: tuple[str, ...] = lanes_.KEYS
    flag: str | None = None
    audit: tuple[str, ...] = ()


def merge_options(config: Mapping[str, Any]) -> MergeOptions:
    """The merge options a configuration of the merge spec stands for."""
    soft = config["on_no_match_source"] == "soft_delete"
    return MergeOptions(
        match_keys=lanes_.KEYS,
        on_match=config["on_match"],
        on_no_match_target=config["on_no_match_target"],
        on_no_match_source=config["on_no_match_source"],
        soft_delete_column=lanes_.FLAG if soft else None,
        soft_delete_active_value=config["active_value"],
    )


GROUPS = {
    "default": None,
    "named": (Group("attrs", ("v",), "overwrite"), Group("fixed", ("w",), "static")),
    "version_overwrite": (Group("ver", ("v",), "version"), Group("ovr", ("w",), "overwrite")),
    "version_static": (Group("ver", ("v",), "version"), Group("fixed", ("w",), "static")),
}


def dimension_options(config: Mapping[str, Any], *, track_history: bool) -> DimensionOptions:
    """The dimension options a configuration of a dimension spec stands for."""
    soft = config["on_no_match_source"] == "soft_delete"
    return DimensionOptions(
        business_key=lanes_.KEYS,
        groups=GROUPS[config["change_detection"]],
        on_no_match_source=config["on_no_match_source"],
        soft_delete_column=lanes_.FLAG if soft else None,
        track_history=track_history,
    )


def _value_batches(flag: bool) -> Batches:
    def build(lanes: Sequence[lanes_.Lane], seed: str) -> list[list[lanes_.Row]]:
        return lanes_.batches(lanes, flag=flag, seed=seed)

    return build


def _source_columns(flag: bool) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in lanes_.schema(flag).fields}


def merge_family(config: Config, updates: UpdateOptions = NO_UPDATE_OPTIONS) -> Family:
    """The standard merge, bound to ``config``."""
    options = replace(merge_options(config), updates=updates)
    flag = bool(config["flag_in_source"])
    columns = _source_columns(flag)
    if options.flag:
        columns[options.flag] = "boolean"

    def step(
        target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str], run: int
    ) -> Rows:
        return merge(target, batch, options, div, run)

    return Family(
        "merge",
        {"write": options.write_block()},
        step,
        columns,
        lanes_.schema(flag),
        _value_batches(flag),
        lanes_.measured,
        flag=options.flag,
    )


def _dimension_family(config: Config, *, track_history: bool) -> Family:
    options = dimension_options(config, track_history=track_history)
    flag = bool(config["flag_in_source"])
    columns = _source_columns(flag)
    columns[options.surrogate_key] = "string"
    columns.update(dict.fromkeys(options.hash_columns, "string"))
    if track_history:
        columns.update({VALID_FROM: "string", VALID_TO: "string", IS_CURRENT: "boolean"})
    if options.flag:
        columns[options.flag] = "boolean"

    def step(
        target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str], run: int
    ) -> Rows:
        if track_history:
            return scd2(target, batch, options, div, run=run)
        return type_1(target, batch, options, div)

    blocks = {"target": options.target_block(), "write": options.write_block()}
    return Family(
        "scd2" if track_history else "type-1",
        blocks,
        step,
        columns,
        lanes_.schema(flag),
        _value_batches(flag),
        lanes_.measured,
        flag=options.flag,
        surrogate_key=options.surrogate_key,
        hashes=options.hash_columns,
        versioned=track_history,
    )


def type_1_family(config: Config) -> Family:
    """A standard dimension, bound to ``config``."""
    return _dimension_family(config, track_history=False)


def scd2_family(config: Config) -> Family:
    """A versioned dimension, bound to ``config``."""
    return _dimension_family(config, track_history=True)


def cdc_options(config: Mapping[str, Any]) -> CdcOptions:
    """The CDC mapping a configuration of the CDC spec stands for."""
    soft = config["on_delete"] == "soft_delete"
    return CdcOptions(
        match_keys=lanes_.KEYS,
        on_delete=config["on_delete"],
        soft_delete_column=lanes_.FLAG if soft else None,
        soft_delete_active_value=config["active_value"],
        ordering=config["ordering"],
    )


def cdc_family(config: Config, updates: UpdateOptions = NO_UPDATE_OPTIONS) -> Family:
    """An explicit CDC mapping over an append-only change log, bound to ``config``."""
    options = replace(cdc_options(config), updates=updates)
    log = changes_.schema(options.ordering)
    columns = {f.name: f.dataType.simpleString() for f in log.fields if f.name != changes_.OP}
    if options.flag:
        columns[options.flag] = "boolean"

    def step(
        target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str], run: int
    ) -> Rows:
        return cdc(target, batch, options, div, run)

    def build(lanes: Sequence[lanes_.Lane], seed: str) -> list[list[lanes_.Row]]:
        return changes_.batches(lanes, ordering=options.ordering, seed=seed)

    blocks = {
        "write": options.write_block(),
        "load": options.load_block(changes_.STRING_FORMAT),
    }
    return Family(
        "cdc",
        blocks,
        step,
        columns,
        log,
        build,
        changes_.measured,
        append=True,
        mirror_exempt=CDC_MIRROR_EXEMPT,
        flag=options.flag,
    )


RULES: dict[str, dict[str, tuple[str, ...] | str]] = {
    "all": {rule: (f"v_{rule}",) for rule in ("never", "set_once", "max", "min", "ignore_nulls")},
    "only": {"set_once": ("v",), "ignore_nulls": "*"},
}
CHANGE_HASH = "row_hash"
HASHES = {
    # The plain columns aren't listed, so a change in them alone isn't loaded.
    ("all", "hash_differs"): ("v_max", "v_ignore_nulls"),
    # Every hashed column has a rule: the hash must not make a discarded change count.
    ("only", "columns_differ"): ("v", "w"),
}
"""What the change hash covers, by rules and ``update_when``; no hash otherwise."""


def update_options(config: Mapping[str, Any]) -> UpdateOptions:
    """The update options a configuration of a rules spec stands for."""
    when = config["update_when"]
    return UpdateOptions(
        when=when,
        rules=RULES[config["rules"]],
        hashed=HASHES.get((config["rules"], when), ()),
        audited=True,
    )


def _with_rules(family: Family, config: Config, updates: UpdateOptions) -> Family:
    """``family`` with a copy of ``v`` for each rule that names one, and audit columns."""
    copies = [
        column for columns in updates.rules.values() for column in columns if column[:2] == "v_"
    ]
    blocks = dict(family.blocks)
    audit = "'${run.id}'"
    blocks["target"] = {
        **blocks.get("target", {}),
        "audit_columns": {CREATED_BY: {"expr": audit, "on_update": "keep"}, UPDATED_BY: audit},
    }
    if copies:
        blocks["steps"] = [{"derive": {"columns": dict.fromkeys(copies, "v")}}]
    if updates.hashed:
        detection = {"name": CHANGE_HASH, "columns": list(updates.hashed)}
        blocks["keys"] = {"change_detection": detection}

    def step(
        target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str], run: int
    ) -> Rows:
        derived = [{**row, **dict.fromkeys(copies, row["v"])} for row in batch]
        return family.step(target, derived, div, run)

    added = [*copies, CREATED_BY, UPDATED_BY, *([CHANGE_HASH] if updates.hashed else [])]
    return replace(
        family,
        name=f"{family.name}-rules",
        blocks=blocks,
        step=step,
        columns={**family.columns, **dict.fromkeys(added, "string")},
        hashes=(CHANGE_HASH,) if updates.hashed else (),
        # Rules make the target differ from upstream on purpose.
        mirror_exempt=None,
        audit=(CREATED_BY, UPDATED_BY),
    )


def merge_rules_family(config: Config) -> Family:
    """The standard merge with update rules, bound to ``config``."""
    updates = update_options(config)
    plain = {
        "on_match": "update",
        "on_no_match_target": "insert",
        "on_no_match_source": "soft_delete",
        "active_value": None,
        "flag_in_source": False,
        **config,
    }
    return _with_rules(merge_family(plain, updates), config, updates)


def cdc_rules_family(config: Config) -> Family:
    """An explicit CDC mapping with update rules, bound to ``config``."""
    updates = update_options(config)
    plain = {
        "on_delete": "soft_delete",
        "active_value": None,
        "ordering": "timestamp",
        **config,
    }
    return _with_rules(cdc_family(plain, updates), config, updates)


FAMILIES: dict[str, Callable[[Config], Family]] = {
    "merge": merge_family,
    "type-1": type_1_family,
    "scd2": scd2_family,
    "cdc": cdc_family,
    "merge-rules": merge_rules_family,
    "cdc-rules": cdc_rules_family,
}
