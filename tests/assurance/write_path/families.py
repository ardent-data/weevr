"""How each family turns a spec configuration into a thread and a model step.

A ``Family`` is what the sequence runner needs to know about one kind of write: the
thread's blocks, the model's step, the target's columns, and the columns the engine
manages (checked for stability, not compared by value).
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pyspark.sql.types import StructType

import assurance.write_path.changes as changes_
import assurance.write_path.lanes as lanes_
from assurance.covering import Config
from assurance.write_path.model import (
    IS_CURRENT,
    VALID_FROM,
    VALID_TO,
    CdcOptions,
    DimensionOptions,
    Group,
    MergeOptions,
    Rows,
    cdc,
    merge,
    scd2,
    type_1,
)
from assurance.write_path.specs import CDC_MIRROR_EXEMPT

# (target, batch, divergences, run number) -> target
Step = Callable[[Rows | None, Sequence[Mapping[str, Any]], Collection[str], int], Rows]


# (lanes, seed) -> each run's batch; (lane index, batches) -> the history measured
Batches = Callable[[Sequence[lanes_.Lane], str], list[list[lanes_.Row]]]
Measure = Callable[[int, Sequence[Sequence[Mapping[str, Any]]]], tuple[str, ...]]


@dataclass(frozen=True)
class Family:
    """One kind of write, bound to one configuration.

    ``append`` writes each batch onto the source (a change log) instead of replacing it;
    ``shapes`` limits the lanes' key shapes; ``mirror_exempt`` turns on the upstream mirror
    and names the steps it leaves out.
    """

    name: str
    blocks: dict[str, Any]
    step: Step
    flag_in_source: bool
    columns: dict[str, str]
    schema: StructType
    batches: Batches
    measured: Measure
    surrogate_key: str | None = None
    hashes: tuple[str, ...] = ()
    null_keys_match: bool = False
    versioned: bool = False
    append: bool = False
    shapes: tuple[str, ...] | None = None
    mirror_exempt: tuple[str, ...] | None = None
    match_keys: tuple[str, ...] = lanes_.KEYS
    flag: str | None = None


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


def merge_family(config: Config) -> Family:
    """The standard merge, bound to ``config``."""
    options = merge_options(config)
    flag = bool(config["flag_in_source"])
    columns = _source_columns(flag)
    if options.flag:
        columns[options.flag] = "boolean"

    def step(target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str], _: int):
        return merge(target, batch, options, div)

    return Family(
        "merge",
        {"write": options.write_block()},
        step,
        flag,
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
        flag,
        columns,
        lanes_.schema(flag),
        _value_batches(flag),
        lanes_.measured,
        flag=options.flag,
        surrogate_key=options.surrogate_key,
        hashes=options.hash_columns,
        null_keys_match=True,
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


def cdc_family(config: Config) -> Family:
    """An explicit CDC mapping over an append-only change log, bound to ``config``."""
    options = cdc_options(config)
    log = changes_.schema(options.ordering)
    columns = {f.name: f.dataType.simpleString() for f in log.fields if f.name != changes_.OP}
    if options.flag:
        columns[options.flag] = "boolean"

    def step(
        target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str], _: int
    ) -> Rows:
        return cdc(target, batch, options, div)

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
        False,
        columns,
        log,
        build,
        changes_.measured,
        append=True,
        shapes=("full",),
        mirror_exempt=CDC_MIRROR_EXEMPT,
        flag=options.flag,
    )


FAMILIES: dict[str, Callable[[Config], Family]] = {
    "merge": merge_family,
    "type-1": type_1_family,
    "scd2": scd2_family,
    "cdc": cdc_family,
}
