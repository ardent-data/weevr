"""How each family turns a spec configuration into a thread and a model step.

A ``Family`` is what the sequence runner needs to know about one kind of write: the
thread's blocks, the model's step, the target's columns, and the columns the engine
manages (checked for stability, not compared by value).
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import assurance.write_path.lanes as lanes_
from assurance.covering import Config
from assurance.write_path.model import (
    DimensionOptions,
    Group,
    MergeOptions,
    Rows,
    merge,
    type_1,
)

Step = Callable[[Rows | None, Sequence[Mapping[str, Any]], Collection[str]], Rows]


@dataclass(frozen=True)
class Family:
    """One kind of write, bound to one configuration."""

    name: str
    blocks: dict[str, Any]
    step: Step
    flag_in_source: bool
    columns: dict[str, str]
    surrogate_key: str | None = None
    hashes: tuple[str, ...] = ()
    null_keys_match: bool = False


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


def dimension_options(config: Mapping[str, Any]) -> DimensionOptions:
    """The dimension options a configuration of a dimension spec stands for."""
    soft = config["on_no_match_source"] == "soft_delete"
    groups = None
    if config["change_detection"] == "named":
        groups = (Group("attrs", ("v",), "overwrite"), Group("fixed", ("w",), "static"))
    return DimensionOptions(
        business_key=lanes_.KEYS,
        groups=groups,
        on_no_match_source=config["on_no_match_source"],
        soft_delete_column=lanes_.FLAG if soft else None,
    )


def _source_columns(flag: bool) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in lanes_.schema(flag).fields}


def merge_family(config: Config) -> Family:
    """The standard merge, bound to ``config``."""
    options = merge_options(config)
    flag = bool(config["flag_in_source"])
    columns = _source_columns(flag)
    if options.flag:
        columns[options.flag] = "boolean"

    def step(target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str]):
        return merge(target, batch, options, div)

    return Family("merge", {"write": options.write_block()}, step, flag, columns)


def type_1_family(config: Config) -> Family:
    """A standard dimension, bound to ``config``."""
    options = dimension_options(config)
    columns = _source_columns(False)
    columns[options.surrogate_key] = "string"
    columns.update(dict.fromkeys(options.hash_columns, "string"))
    if options.flag:
        columns[options.flag] = "boolean"

    def step(target: Rows | None, batch: Sequence[Mapping[str, Any]], div: Collection[str]):
        return type_1(target, batch, options, div)

    blocks = {"target": options.target_block(), "write": options.write_block()}
    return Family(
        "type-1",
        blocks,
        step,
        False,
        columns,
        surrogate_key=options.surrogate_key,
        hashes=options.hash_columns,
        null_keys_match=True,
    )


FAMILIES: dict[str, Callable[[Config], Family]] = {
    "merge": merge_family,
    "type-1": type_1_family,
}
