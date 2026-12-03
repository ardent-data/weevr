"""Tests for recording load-time provenance on the telemetry tree."""

from __future__ import annotations

import json

from weevr.config.document import Provenance, ResolvedDocument
from weevr.config.param_provenance import (
    ParamDeclaration,
    ParamPin,
    ParamProvenance,
    RegistryDeclaration,
)
from weevr.model.loom import Loom
from weevr.model.thread import Thread
from weevr.model.weave import Weave
from weevr.telemetry.provenance import registry_tier_attributes, with_provenance
from weevr.telemetry.span import ExecutionSpan
from weevr.telemetry.tree import LoomNode, ParamOrigin, ThreadNode, WeaveNode


def _span(name: str, sid: str) -> ExecutionSpan:
    return ExecutionSpan(
        trace_id="a" * 32, span_id=sid.ljust(16, "0"), name=name, attributes={"keep": 1}
    )


def _thread_model(name: str) -> Thread:
    return Thread.model_validate(
        {
            "name": name,
            "config_version": "2.0",
            "sources": {"main": {"type": "delta", "alias": "src"}},
            "target": {"path": "tgt"},
        }
    )


_CONN = RegistryDeclaration(tier="project", file="weevr.yaml", pointer="/connections/lake")
_LOOKUP = RegistryDeclaration(tier="weave", file="dim.weave", pointer="/lookups/ref")


def _documents() -> ResolvedDocument:
    thread_doc = ResolvedDocument(
        model=_thread_model("customer"),
        kind="thread",
        name="customer",
        provenance=Provenance(connections={"lake": _CONN}, lookups={"ref": _LOOKUP}),
    )
    weave_doc = ResolvedDocument(
        model=Weave.model_validate(
            {"config_version": "2.0", "name": "dim", "threads": ["customer"]}
        ),
        kind="weave",
        name="dim",
        children={"customer": thread_doc},
        provenance=Provenance(connections={"lake": _CONN}),
    )
    return ResolvedDocument(
        model=Loom.model_validate({"name": "nightly", "config_version": "2.0", "weaves": ["dim"]}),
        kind="loom",
        name="nightly",
        children={"dim": weave_doc},
        provenance=Provenance(
            params={
                "env": ParamProvenance(
                    source="runtime",
                    spec=ParamDeclaration(tier="loom", file="n.loom", pointer="/params/env"),
                ),
                "day": ParamProvenance(
                    source="inherited",
                    pin=ParamPin(entry="dim", file="n.loom", pointer="/weaves/0/params/day"),
                ),
            },
            connections={"lake": _CONN},
        ),
    )


def _tree() -> LoomNode:
    thread = ThreadNode(span=_span("thread:customer", "t1"))
    weave = WeaveNode(span=_span("weave:dim", "w1"), threads={"customer": thread})
    return LoomNode(span=_span("loom:nightly", "l1"), weaves={"dim": weave})


def test_param_provenance_on_the_root_only() -> None:
    root = with_provenance(_tree(), _documents())
    assert isinstance(root, LoomNode)
    assert root.param_provenance == {
        "env": ParamOrigin(source="runtime", tier="loom", file="n.loom", pointer="/params/env"),
        "day": ParamOrigin(
            source="inherited",
            pin_entry="dim",
            pin_file="n.loom",
            pin_pointer="/weaves/0/params/day",
        ),
    }
    assert root.weaves["dim"].param_provenance is None


def test_registry_tiers_on_every_node_span() -> None:
    root = with_provenance(_tree(), _documents())
    assert isinstance(root, LoomNode)
    assert root.span.attributes == {"keep": 1, "weevr.registry.connections.lake.tier": "project"}
    thread = root.weaves["dim"].threads["customer"]
    assert thread.span.attributes == {
        "keep": 1,
        "weevr.registry.connections.lake.tier": "project",
        "weevr.registry.lookups.ref.tier": "weave",
    }


def test_provenance_holds_names_and_locations_only() -> None:
    root = with_provenance(_tree(), _documents())
    text = json.dumps(root.model_dump(mode="json"))
    assert "value" not in json.loads(text)["param_provenance"]["env"]


def test_unmatched_node_left_as_is() -> None:
    tree = _tree()
    weave = tree.weaves["dim"].model_copy(
        update={"threads": {"other": ThreadNode(span=_span("thread:other", "t2"))}}
    )
    root = with_provenance(tree.model_copy(update={"weaves": {"dim": weave}}), _documents())
    assert isinstance(root, LoomNode)
    assert root.weaves["dim"].threads["other"].span.attributes == {"keep": 1}


def test_registry_tier_attributes_empty_without_declarations() -> None:
    doc = ResolvedDocument(model=_thread_model("t"), kind="thread", name="t")
    assert registry_tier_attributes(doc) == {}
