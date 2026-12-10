"""Tests for the guarantees registry and its link to the guarantees reference page."""

from __future__ import annotations

from pathlib import Path

import pytest

from assurance.registry import (
    DOCS_PAGE,
    REGISTRY_PATH,
    RegistryError,
    check_against_docs,
    docs_anchors,
    load_registry,
)

GUARANTEE = """\
  - name: merge.batch-match-keys-unique
    kind: guarantee
    anchor: merge-batch-match-keys-unique
"""

ASSUMPTION = """\
  - name: runtime.comparable-clocks
    kind: assumption
    anchor: runtime-comparable-clocks
    trust_basis:
      class: operational-precondition
      evidence: "skewed-clock recovery test"
"""

PAGE = """\
# Guarantees

### Batch match keys are unique {#merge-batch-match-keys-unique}

Text.

### Comparable clocks {#runtime-comparable-clocks}

Text.
"""


def _registry(tmp_path: Path, entries: str, header: str = "version: 1\n") -> Path:
    path = tmp_path / "guarantees.yaml"
    path.write_text(header + "entries:\n" + entries)
    return path


class TestTheRepositoryRegistry:
    def test_loads(self) -> None:
        registry = load_registry(REGISTRY_PATH)
        assert registry.entries

    def test_every_entry_resolves_to_the_docs_page_and_back(self) -> None:
        registry = load_registry(REGISTRY_PATH)
        assert check_against_docs(registry, DOCS_PAGE.read_text()) == []


class TestLoad:
    def test_valid_registry(self, tmp_path: Path) -> None:
        registry = load_registry(_registry(tmp_path, GUARANTEE + ASSUMPTION))
        assert registry.names() == {"merge.batch-match-keys-unique", "runtime.comparable-clocks"}
        assumption = registry.get("runtime.comparable-clocks")
        assert assumption.trust_basis is not None
        assert assumption.trust_basis.basis_class == "operational-precondition"

    def test_relies_on_an_assumption(self, tmp_path: Path) -> None:
        entries = GUARANTEE + "    relies_on: [runtime.comparable-clocks]\n" + ASSUMPTION
        registry = load_registry(_registry(tmp_path, entries))
        assert registry.get("merge.batch-match-keys-unique").relies_on == (
            "runtime.comparable-clocks",
        )

    @pytest.mark.parametrize(
        ("entries", "header", "fragment"),
        [
            (GUARANTEE, "version: 2\n", "version"),
            (GUARANTEE + "    note: x\n", "version: 1\n", "unknown key"),
            (GUARANTEE + GUARANTEE, "version: 1\n", "duplicate"),
            (
                GUARANTEE + "    trust_basis: {class: documented, evidence: x}\n",
                "version: 1\n",
                "trust_basis",
            ),
            (
                ASSUMPTION.replace(
                    "    trust_basis:\n      class: operational-precondition\n"
                    '      evidence: "skewed-clock recovery test"\n',
                    "",
                ),
                "version: 1\n",
                "trust_basis",
            ),
            (
                ASSUMPTION.replace("operational-precondition", "trusted"),
                "version: 1\n",
                "class",
            ),
            (GUARANTEE + "    relies_on: [nowhere.unknown]\n", "version: 1\n", "relies_on"),
            (
                GUARANTEE.replace("merge.batch", "merge.other").replace(
                    "merge-batch", "merge-other"
                )
                + GUARANTEE
                + "    relies_on: [merge.other-match-keys-unique]\n",
                "version: 1\n",
                "relies_on",
            ),
            (GUARANTEE.replace("kind: guarantee", "kind: promise"), "version: 1\n", "kind"),
            (GUARANTEE.replace("anchor: merge-batch", "anchor: other"), "version: 1\n", "anchor"),
            (GUARANTEE.replace("merge.batch", "Merge Batch"), "version: 1\n", "name"),
        ],
        ids=[
            "unknown-version",
            "unknown-key",
            "duplicate-name",
            "trust-basis-on-guarantee",
            "assumption-without-trust-basis",
            "unknown-trust-class",
            "relies-on-unknown",
            "relies-on-a-guarantee",
            "unknown-kind",
            "anchor-not-derived-from-name",
            "malformed-name",
        ],
    )
    def test_rejects(self, tmp_path: Path, entries: str, header: str, fragment: str) -> None:
        with pytest.raises(RegistryError, match=fragment):
            load_registry(_registry(tmp_path, entries, header))


class TestDocsLink:
    def test_consistent(self, tmp_path: Path) -> None:
        registry = load_registry(_registry(tmp_path, GUARANTEE + ASSUMPTION))
        assert check_against_docs(registry, PAGE) == []

    def test_entry_without_heading(self, tmp_path: Path) -> None:
        registry = load_registry(_registry(tmp_path, GUARANTEE + ASSUMPTION))
        page = PAGE.replace(" {#runtime-comparable-clocks}", "")
        problems = check_against_docs(registry, page)
        assert any("runtime-comparable-clocks" in p and "no heading" in p for p in problems)

    def test_heading_without_entry(self, tmp_path: Path) -> None:
        registry = load_registry(_registry(tmp_path, GUARANTEE))
        problems = check_against_docs(registry, PAGE)
        assert any("runtime-comparable-clocks" in p and "no registry entry" in p for p in problems)

    def test_anchors_only_on_headings(self) -> None:
        text = "### Title {#a-b}\n\nParagraph with {#not-an-anchor} inline.\n## Other {#c}\n"
        assert docs_anchors(text) == {"a-b", "c"}
