"""Known divergences: documented behaviour the engine doesn't follow yet.

Each entry names what the docs say, when it applies and exactly what the engine does
instead. The model applies the entry where its condition holds, so the comparison expects
precisely the engine's behaviour there and the documented behaviour everywhere else.

An entry is strict both ways: when the engine is fixed, the comparison fails until the
entry is removed, and an entry that changes no expected row over its family's array fails
(``test_divergences.py``). Adding an entry weakens the checks: it needs the maintainers'
approval and a line in the pull request.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Divergence:
    """A documented behaviour, the condition it fails under, and what happens instead."""

    name: str
    families: tuple[str, ...]
    documented: str
    engine: str
    fix: str


MERGE_KEEPS_SOURCE_FLAG = "merge-keeps-the-sources-delete-flag"
CHANGE_HASH_MISSES = "change-hash-misses-ambiguous-values"
DIMENSION_KEEPS_SOURCE_FLAG = "dimension-keeps-the-sources-delete-flag"
FIRST_VERSION_AT_RUN_TIME = "scd2-first-version-starts-at-run-time"
MERGE_KEEPS_MISSING_COLUMNS = "merge-keeps-missing-columns-on-update"

DIVERGENCES: dict[str, Divergence] = {
    entry.name: entry
    for entry in (
        Divergence(
            name=MERGE_KEEPS_SOURCE_FLAG,
            families=("merge",),
            documented=(
                "With on_no_match_source: soft_delete, matched updates and new inserts get "
                "soft_delete_active_value in the soft-delete column, or null when it is unset."
            ),
            engine=(
                "When the source has a column of that name, a merge after the first write "
                "writes the source's value instead; the first write follows the docs."
            ),
            fix="Write the active value (or null) on every merge, whatever the source holds.",
        ),
        Divergence(
            name=CHANGE_HASH_MISSES,
            families=("type-1", "scd2"),
            documented=(
                "A dimension updates a row when its values change; change detection maps "
                "null to a sentinel so that null-to-value changes are seen."
            ),
            engine=(
                "A change to a live row is missed when the old and new values join to the "
                "same text: null and the text __NULL__, or a | moving between adjacent "
                "columns. A row brought back from a soft delete gets the new values. A versioned "
                "dimension hashes only its version groups; overwrite columns compare value by "
                "value, so their changes are never missed."
            ),
            fix="Hash values so that null, __NULL__ and separators can't collide.",
        ),
        Divergence(
            name=DIMENSION_KEEPS_SOURCE_FLAG,
            families=("type-1", "scd2"),
            documented=(
                "With on_no_match_source: soft_delete, a dimension writes "
                "soft_delete_active_value on rows it inserts or brings back, null when unset."
            ),
            engine=(
                "With the active value unset and a source column of that name, every insert, "
                "update and new version keeps the source's value, the first write included. "
                "Default (auto) change detection hashes that column with the data, so a change "
                "to it alone updates a row or opens a new version."
            ),
            fix=(
                "Write the active value (or null) whatever the source holds, as for merge, and "
                "leave the soft-delete column out of auto change detection."
            ),
        ),
        Divergence(
            name=FIRST_VERSION_AT_RUN_TIME,
            families=("scd2",),
            documented="A key's first version starts at dates.min (default 1970-01-01).",
            engine="A key's first version starts at the run's time.",
            fix="Start a key's first version at dates.min.",
        ),
        Divergence(
            name=MERGE_KEEPS_MISSING_COLUMNS,
            families=("drift",),
            documented=(
                "With schema_drift: adaptive, columns the output lacks are written as null."
            ),
            engine=(
                "A merge writes null only on the rows it inserts; rows it updates keep their "
                "stored value in the missing column."
            ),
            fix="Decide null or kept for updated rows, and make the engine and docs agree.",
        ),
    )
}


def of_family(family: str) -> frozenset[str]:
    """The names of the entries that apply to ``family``."""
    return frozenset(name for name, entry in DIVERGENCES.items() if family in entry.families)
