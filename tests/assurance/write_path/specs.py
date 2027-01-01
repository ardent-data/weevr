"""What each write-path family varies, and how many runs each profile spends on it.

Factors are table-level and fixed for a sequence; steps are what happens to one lane's key
from run to run (the step names are defined in ``lanes.py``). Thinning a spec weakens the
checks built on it.

**Budget.** A run costs 2.3-4.6 s locally; the ``ci`` profile has 8 minutes of test time on
the CI runner (4 vCPUs, four workers) for every family, so the job ends before the suite
job beside it. Measured: 395 s on the runner, before the two rules families, which add ~70 s
shared by the workers; on 4 pinned local CPUs 262 s with four workers, 314 s with two (the
runs are CPU-bound, so more workers help little).
Runs per family under ``ci``:

- merge: ``MERGE``'s pairwise array, 10 sequences of 4 runs plus 1 per empty batch (44),
  a rerun check with and without deletion vectors (6) and a lane alone (4): 54 runs, ~130 s
  of test time (measured locally).
- merge-rules: ``MERGE_RULES``'s pairwise array, 4 sequences of 4 runs: 16 runs, ~40 s.
- cdc-rules: ``CDC_RULES``'s pairwise array, 2 sequences of 4 runs: 8 runs, ~29 s.
- rejected input (all families): 8 cases of 2 runs, 1 of 1, 1 accepted: ~33 s.
- type-1: ``TYPE_1``'s pairwise array, 7 sequences of 4 runs plus 1 per empty batch, and a
  rerun check (3): 34 runs, ~73 s.
- scd2: ``SCD2``'s pairwise array, 10 sequences, and a rerun check: 46 runs, ~168 s.
- cdc: ``CDC``'s pairwise array; every lane a full key (CDC rejects null keys): 27 runs, ~125 s.
- scope (``test_scope.py``): four kinds of write by two forms, 5 runs each: 40 runs.
- delta-cdf: ``DELTA_CDF``'s pairwise array, 4 runs plus 1 for an empty first run.

``milestone`` repeats each array with ``FILLS["milestone"]`` value fills; ``campaign`` draws
``CAMPAIGN_SEQUENCES`` random configurations and histories per family from the run's seed.
"""

from __future__ import annotations

from assurance.covering import Factor, Spec

FILLS = {"ci": 1, "milestone": 5, "dev": 1}
CAMPAIGN_SEQUENCES = 40

# A lane that has its key in the batch with the values it had last time is "same"; the
# other steps are defined by ``lanes.classify``. Merge and both dimension kinds share them.
KEY_STEPS: dict[str, tuple[str, ...]] = {
    "absent": ("absent", "new"),
    "new": ("same", "changed", "to_null", "piped", "gone"),
    "same": ("same", "changed", "to_null", "piped", "gone"),
    "changed": ("same", "changed", "to_null", "gone"),
    # v is null after to_null, so a second to_null needs a value in between.
    "to_null": ("from_null", "look_alike", "changed", "gone"),
    "from_null": ("same", "to_null", "gone"),
    "look_alike": ("same", "to_null", "gone"),
    # piped then same would leave nothing for a later piped to change.
    "piped": ("shifted", "changed", "gone"),
    "shifted": ("same", "changed", "gone"),
    "gone": ("still_gone", "back_same", "back_changed"),
    "still_gone": ("still_gone", "back_same", "back_changed"),
    "back_same": ("same", "changed", "gone"),
    "back_changed": ("same", "changed", "gone"),
}

# A source flag column means something only to a soft delete.
SOURCE_FLAG_NEEDS_SOFT_DELETE = (
    {"on_no_match_source": "ignore", "flag_in_source": True},
    {"on_no_match_source": "hard_delete", "flag_in_source": True},
)

MERGE = Spec(
    family="merge",
    factors=(
        Factor("on_match", ("update", "ignore")),
        Factor("on_no_match_target", ("insert", "ignore")),
        Factor("on_no_match_source", ("ignore", "hard_delete", "soft_delete")),
        Factor("active_value", (None, False)),
        Factor("flag_in_source", (False, True)),
        Factor("empty_batch", (False, True)),
    ),
    # The active value, like a source flag column, means something only to a soft delete.
    forbidden=(
        {"on_no_match_source": "ignore", "active_value": False},
        {"on_no_match_source": "hard_delete", "active_value": False},
        *SOURCE_FLAG_NEEDS_SOFT_DELETE,
    ),
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)

# Update rules, ``update_when`` and audit columns. "all" gives a copy of ``v`` to each rule
# beside the plain columns; "only" leaves no column without a rule, so a rule alone decides
# whether a row is updated. An audit column names the run that last updated each row. Deletes
# are soft, so that rows come back; a hard delete leaves no row for a rule to act on.
MERGE_RULES = Spec(
    family="merge-rules",
    factors=(
        Factor("rules", ("all", "only")),
        Factor("update_when", ("columns_differ", "hash_differs", "always")),
    ),
    # With a rule on every column, comparing columns is the case the rules decide alone.
    forbidden=(
        {"rules": "only", "update_when": "hash_differs"},
        {"rules": "only", "update_when": "always"},
    ),
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)

TYPE_1 = Spec(
    family="type-1",
    factors=(
        Factor("on_no_match_source", ("ignore", "hard_delete", "soft_delete")),
        Factor("change_detection", ("default", "named")),
        Factor("flag_in_source", (False, True)),
        Factor("empty_batch", (False, True)),
    ),
    forbidden=SOURCE_FLAG_NEEDS_SOFT_DELETE,
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)

SCD2 = Spec(
    family="scd2",
    factors=(
        Factor("on_no_match_source", ("ignore", "hard_delete", "soft_delete")),
        Factor("change_detection", ("default", "version_overwrite", "version_static")),
        Factor("flag_in_source", (False, True)),
        Factor("empty_batch", (False, True)),
    ),
    forbidden=SOURCE_FLAG_NEEDS_SOFT_DELETE,
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)

# CDC steps name a window's change rows for one key (``changes.classify``); what may follow
# depends on whether the key is live upstream, deleted, or never held.
_LIVE_NEXT = (
    "quiet",
    "update",
    "twice",
    "delete",
    "replace",
    "replace_tie",
    "replace_update",
    "tie",
    "stale_insert",
)
_GONE_NEXT = ("quiet_gone", "revive", "revive_update", "revive_twice")
CDC_STEPS: dict[str, tuple[str, ...]] = {
    "absent": ("absent", "insert", "update_new", "delete_new"),
    "delete_new": ("absent", "insert", "update_new"),
    **{
        step: (*_LIVE_NEXT, "replay_live")
        for step in (
            "insert",
            "update_new",
            "update",
            "twice",
            "replace",
            "replace_tie",
            "replace_update",
            "stale_insert",
            "revive",
            "revive_update",
            "revive_twice",
            "replay_live",
        )
    },
    "quiet": _LIVE_NEXT,
    # A delete for a key already deleted is "replay_gone" (right after the delete).
    **{step: (*_GONE_NEXT, "replay_gone") for step in ("delete", "tie", "replay_gone")},
    "quiet_gone": _GONE_NEXT,
}
# The docs let the target keep its row where upstream would take an insert's new values
# (execution-modes.md § CDC: "an insert carrying different values for a key whose row is
# live is skipped without an error"); the mirror leaves such a lane out from that step on.
CDC_MIRROR_EXEMPT = ("stale_insert",)

CDC = Spec(
    family="cdc",
    factors=(
        Factor("on_delete", ("hard_delete", "soft_delete")),
        Factor("active_value", (None, False)),
        Factor("ordering", ("timestamp", "string")),
        Factor("empty_batch", (False, True)),
    ),
    forbidden=({"on_delete": "hard_delete", "active_value": False},),
    start=("absent", "insert", "update_new", "delete_new"),
    then=CDC_STEPS,
    runs=4,
)

CDC_RULES = Spec(
    family="cdc-rules",
    factors=(
        Factor("rules", ("all", "only")),
        Factor("update_when", ("columns_differ",)),
    ),
    start=("absent", "insert", "update_new", "delete_new"),
    then=CDC_STEPS,
    runs=4,
)

# delta_cdf follows an upstream table through real Delta commits. A lane's values are its
# upstream row in each window (None: not in the table); the target must match upstream.
DELTA_CDF = Spec(
    family="delta-cdf",
    factors=(
        Factor("on_delete", ("hard_delete", "soft_delete")),
        # merge: one MERGE per window; several: a DELETE then two MERGEs; overwrite: the
        # whole table rewritten (a delete and an insert for every row, at one version).
        Factor("mutation", ("merge", "several", "overwrite")),
        Factor("empty_first", (False, True)),
    ),
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)
