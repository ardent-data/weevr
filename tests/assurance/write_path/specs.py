"""What each write-path family varies, and how many runs each profile spends on it.

Factors are table-level and fixed for a sequence; steps are what happens to one lane's key
from run to run (the step names are defined in ``lanes.py``). Thinning a spec weakens the
checks built on it.

**Budget.** A run costs ~2.3 s locally; the ``ci`` profile has 3 minutes on two workers for
every family, about 120 runs. Runs per family under ``ci``:

- merge: ``MERGE``'s pairwise array, 10 sequences of 4 runs plus 1 per empty batch (44),
  a rerun check (3) and a lane alone (4): 51 runs, 126 s of test time (measured locally).
- rejected input (all families): 8 cases of 2 runs, 1 of 1, 1 accepted: ~33 s.
- type-1: ``TYPE_1``'s pairwise array, 6 sequences of 4 runs plus 1 per empty batch, and a
  rerun check (3).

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

MERGE = Spec(
    family="merge",
    factors=(
        Factor("on_match", ("update", "ignore")),
        Factor("on_no_match_target", ("insert", "ignore")),
        Factor("on_no_match_source", ("ignore", "delete", "soft_delete")),
        Factor("active_value", (None, False)),
        Factor("flag_in_source", (False, True)),
        Factor("empty_batch", (False, True)),
    ),
    # The active value and a source flag column mean something only to a soft delete.
    forbidden=(
        {"on_no_match_source": "ignore", "active_value": False},
        {"on_no_match_source": "delete", "active_value": False},
        {"on_no_match_source": "ignore", "flag_in_source": True},
        {"on_no_match_source": "delete", "flag_in_source": True},
    ),
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)

# A source flag column means something only to a soft delete.
SOURCE_FLAG_NEEDS_SOFT_DELETE = (
    {"on_no_match_source": "ignore", "flag_in_source": True},
    {"on_no_match_source": "delete", "flag_in_source": True},
)

TYPE_1 = Spec(
    family="type-1",
    factors=(
        Factor("on_no_match_source", ("ignore", "delete", "soft_delete")),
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
        Factor("on_no_match_source", ("ignore", "delete", "soft_delete")),
        Factor("change_detection", ("default", "version_overwrite", "version_static")),
        Factor("flag_in_source", (False, True)),
        Factor("empty_batch", (False, True)),
    ),
    forbidden=SOURCE_FLAG_NEEDS_SOFT_DELETE,
    start=("absent", "new"),
    then=KEY_STEPS,
    runs=4,
)
