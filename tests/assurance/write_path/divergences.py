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
    family: str
    documented: str
    engine: str
    fix: str


MERGE_KEEPS_SOURCE_FLAG = "merge-keeps-the-sources-delete-flag"

DIVERGENCES: dict[str, Divergence] = {
    entry.name: entry
    for entry in (
        Divergence(
            name=MERGE_KEEPS_SOURCE_FLAG,
            family="merge",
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
    )
}


def of_family(family: str) -> frozenset[str]:
    """The names of the entries that apply to ``family``."""
    return frozenset(name for name, entry in DIVERGENCES.items() if entry.family == family)
