"""Turn a declared test space into a small fixed set of cases that covers it.

A ``Spec`` declares what a family of checks varies:

- **factors**: settings with a few levels each, fixed for a whole case. ``pairwise`` picks
  table configurations so that every pair of levels of two factors appears together at
  least once.
- **steps**: what can happen to one key from run to run. ``histories`` picks sequences of
  steps so that every allowed step-to-step transition appears at least once.

Both are deterministic: the same spec gives the same cases in the same order. Combinations
that mean nothing are declared in ``forbidden``; a pair that can't appear only because of
how the forbidden combinations interact is an error when the spec is built, never a silent
gap. ``assert_covered`` checks what a run reached against the spec, and names what is missing.

Removing a factor, level, step or transition, or adding a forbidden combination, weakens
the checks built on the spec.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

Level = str | bool | int | None
Config = dict[str, Level]
History = tuple[str, ...]
Pair = frozenset[tuple[str, Level]]
Transition = tuple[str, str]

# Cases are found by enumerating the whole space, so keep it small.
MAX_SPACE = 20_000


class SpecError(ValueError):
    """A spec is malformed or can't be covered."""


@dataclass(frozen=True)
class Factor:
    """A setting and the levels it takes."""

    name: str
    levels: tuple[Level, ...]


@dataclass(frozen=True)
class Spec:
    """What a family of checks varies.

    ``start`` holds the steps a history may begin with and ``then`` the steps allowed after
    each step. ``runs`` is the length of a history.
    """

    family: str
    factors: tuple[Factor, ...]
    forbidden: tuple[Mapping[str, Level], ...] = ()
    start: tuple[str, ...] = ()
    then: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    runs: int = 3

    def __post_init__(self) -> None:
        """Check the spec, including that every allowed pair and transition is reachable."""
        self._check_factors()
        self._check_steps()
        missing = allowed_pairs(self) - reached_pairs(self.configs())
        if missing:
            raise SpecError(
                f"{self.family}: the forbidden combinations leave no case for {_show(missing)}; "
                "forbid the pair itself if it means nothing"
            )
        unreached = self.transitions() - reached_transitions(self.walks())
        if unreached:
            raise SpecError(f"{self.family}: no history of {self.runs} runs has {_show(unreached)}")

    def _check_factors(self) -> None:
        names = [factor.name for factor in self.factors]
        repeated = sorted({name for name in names if names.count(name) > 1})
        if repeated:
            raise SpecError(f"{self.family}: repeated factor {', '.join(repeated)}")
        space = 1
        for factor in self.factors:
            if not factor.levels or len(set(factor.levels)) != len(factor.levels):
                raise SpecError(f"{self.family}: factor {factor.name!r} needs distinct levels")
            space *= len(factor.levels)
        if space > MAX_SPACE:
            raise SpecError(f"{self.family}: {space} combinations, over {MAX_SPACE}")
        levels = {factor.name: factor.levels for factor in self.factors}
        for rule in self.forbidden:
            if not rule:
                raise SpecError(f"{self.family}: an empty forbidden combination forbids everything")
            for name, level in rule.items():
                if level not in levels.get(name, ()):
                    raise SpecError(
                        f"{self.family}: forbidden names unknown level {level!r} of factor {name!r}"
                    )

    def _check_steps(self) -> None:
        known = set(self.then)
        used = {*self.start, *(step for nexts in self.then.values() for step in nexts)}
        if used - known:
            raise SpecError(
                f"{self.family}: no next steps declared for {', '.join(sorted(used - known))}"
            )
        if known and (not self.start or self.runs < 2):
            raise SpecError(f"{self.family}: histories need a start step and at least two runs")
        if known:
            self.walks()

    def allows(self, config: Mapping[str, Level]) -> bool:
        """Return True unless ``config`` contains a forbidden combination."""
        return not any(
            all(name in config and config[name] == level for name, level in rule.items())
            for rule in self.forbidden
        )

    def configs(self) -> list[Config]:
        """Every allowed combination of one level per factor."""
        names = [factor.name for factor in self.factors]
        every = itertools.product(*(factor.levels for factor in self.factors))
        return [
            c for c in (dict(zip(names, levels, strict=True)) for levels in every) if self.allows(c)
        ]

    def transitions(self) -> set[Transition]:
        """Every allowed step-to-step transition."""
        return {(step, after) for step, nexts in self.then.items() for after in nexts}

    def walks(self) -> list[History]:
        """Every allowed history of ``runs`` steps.

        Raises:
            SpecError: when there are more than ``MAX_SPACE`` of them.
        """
        walks: list[History] = [(step,) for step in self.start]
        for _ in range(self.runs - 1):
            walks = [(*walk, after) for walk in walks for after in self.then[walk[-1]]]
            if len(walks) > MAX_SPACE:
                raise SpecError(f"{self.family}: over {MAX_SPACE} histories of {self.runs} runs")
        return walks


def allowed_pairs(spec: Spec) -> set[Pair]:
    """Every pair of levels of two factors that no forbidden combination rules out directly."""
    return {
        frozenset(((a.name, x), (b.name, y)))
        for a, b in itertools.combinations(spec.factors, 2)
        for x in a.levels
        for y in b.levels
        if spec.allows({a.name: x, b.name: y})
    }


def reached_pairs(configs: Iterable[Mapping[str, Level]]) -> set[Pair]:
    """Every pair of levels that appears in one of ``configs``."""
    return {
        frozenset(pair) for config in configs for pair in itertools.combinations(config.items(), 2)
    }


def reached_transitions(histories: Iterable[Sequence[str]]) -> set[Transition]:
    """Every step-to-step transition that appears in one of ``histories``."""
    return {pair for history in histories for pair in itertools.pairwise(history)}


def pairwise(spec: Spec) -> list[Config]:
    """Pick allowed configurations that together hold every allowed pair of levels.

    With a single factor there are no pairs; each of its levels gets a configuration.
    """
    configs = spec.configs()
    if len(spec.factors) < 2:
        return configs
    return [configs[i] for i in _cover([reached_pairs([config]) for config in configs])]


def histories(spec: Spec) -> list[History]:
    """Pick allowed histories that together hold every allowed transition."""
    walks = spec.walks()
    return [walks[i] for i in _cover([reached_transitions([walk]) for walk in walks])]


def _cover(covers: Sequence[set[Pair]] | Sequence[set[Transition]]) -> list[int]:
    """Greedy set cover: positions picked, each adding the most; the first one on a tie."""
    left: set[Pair | Transition] = {item for cover in covers for item in cover}
    picked: list[int] = []
    while left:
        best = max(range(len(covers)), key=lambda i: (len(left.intersection(covers[i])), -i))
        picked.append(best)
        left.difference_update(covers[best])
    return picked


def assert_covered(
    spec: Spec, configs: Iterable[Mapping[str, Level]], reached: Iterable[Sequence[str]]
) -> None:
    """Fail unless ``configs`` and the ``reached`` histories cover the spec.

    Raises:
        AssertionError: naming every missing pair, level and transition.
    """
    configs = list(configs)
    missing: list[str] = []
    pairs = allowed_pairs(spec) - reached_pairs(configs)
    if pairs:
        missing.append(f"pairs {_show(pairs)}")
    seen = {item for config in configs for item in config.items()}
    levels = {(f.name, level) for f in spec.factors for level in f.levels} - seen
    if levels:
        missing.append(f"levels {_show(levels)}")
    transitions = spec.transitions() - reached_transitions(reached)
    if transitions:
        missing.append(f"transitions {_show(transitions)}")
    assert not missing, f"{spec.family} did not reach: {'; '.join(missing)}"


def _show(items: Iterable[Pair] | Iterable[tuple[str, Level]]) -> str:
    def one(item: Pair | tuple[str, Level]) -> str:
        if isinstance(item, frozenset):
            return " + ".join(sorted(f"{name}={level!r}" for name, level in item))
        return f"{item[0]} -> {item[1]}"

    return ", ".join(sorted(one(item) for item in items))
