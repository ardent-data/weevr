"""Load-time provenance recorded on a run's telemetry tree.

The load records where each config's values came from
(:class:`weevr.config.document.Provenance`): per param, its value source and
winning declaration; per registry entry, its declaring tier. This module
copies the names and locations, never the values, onto the matching nodes of
an execute run's tree:

- the run root's param provenance goes on the root node's
  ``param_provenance`` (the node that holds ``resolved_params``);
- each node's registry declarations become
  ``weevr.registry.<block>.<name>.tier`` attributes on its span, so a thread
  span names the tier of every connection it sees as
  ``weevr.registry.connections.<name>.tier``.

Tree nodes and document nodes are matched by name: a loom's weaves and a
weave's threads are keyed by effective name in both.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from weevr.telemetry.tree import LoomNode, ParamOrigin, ThreadNode, WeaveNode

if TYPE_CHECKING:
    from weevr.config.document import ResolvedDocument
    from weevr.config.param_provenance import RegistryDeclaration

REGISTRY_BLOCKS = (
    "connections",
    "audit_templates",
    "lookups",
    "column_sets",
    "variables",
    "defaults",
)
"""The provenance blocks recorded as registry tier attributes, in attribute order."""

type _Node = LoomNode | WeaveNode | ThreadNode


def registry_tier_attributes(document: ResolvedDocument) -> dict[str, str]:
    """The registry tier attributes of one config: ``weevr.registry.<block>.<name>.tier``.

    Args:
        document: The config's node of the resolved document tree.

    Returns:
        Each declaration the config sees, by attribute name, mapped to its
        declaring tier (``project``, ``loom``, ``weave`` or ``thread``).
    """
    attributes: dict[str, str] = {}
    for block in REGISTRY_BLOCKS:
        declarations: Mapping[str, RegistryDeclaration] = getattr(document.provenance, block)
        for name, declaration in declarations.items():
            attributes[f"weevr.registry.{block}.{name}.tier"] = declaration.tier
    return attributes


def with_provenance(root: _Node, document: ResolvedDocument) -> _Node:
    """Return the run root with the load's provenance recorded on it and its subtree.

    Args:
        root: The run's outermost node.
        document: The resolved document of the config that ran.

    Returns:
        A copy of ``root`` whose ``param_provenance`` holds the document's
        param provenance and whose spans, at every level, carry the matching
        document node's registry tier attributes. A node with no matching
        document node is left unchanged, and so is its whole subtree.
    """
    params = {name: ParamOrigin.of(record) for name, record in document.provenance.params.items()}
    return _with_tiers(root, document).model_copy(update={"param_provenance": params})


def _with_tiers(node: _Node, document: ResolvedDocument) -> _Node:
    """Copy ``node`` with its span's registry tier attributes, then each child's."""
    span = node.span.model_copy(
        update={"attributes": {**node.span.attributes, **registry_tier_attributes(document)}}
    )
    update: dict[str, object] = {"span": span}
    if isinstance(node, LoomNode):
        update["weaves"] = _children(node.weaves, document)
    elif isinstance(node, WeaveNode):
        update["threads"] = _children(node.threads, document)
    return node.model_copy(update=update)


def _children[N: _Node](children: Mapping[str, N], document: ResolvedDocument) -> dict[str, N]:
    """Each child node with its tiers, matched to the document's child of the same name."""
    matched: dict[str, N] = {}
    for name, child in children.items():
        child_doc = document.children.get(name)
        matched[name] = child if child_doc is None else _with_tiers(child, child_doc)  # type: ignore[assignment]
    return matched
