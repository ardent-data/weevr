"""Model validation leaves the data it is given unchanged."""

from __future__ import annotations

import copy
from typing import Any

import pytest
from pydantic import BaseModel

from weevr.model.pipeline import EffectiveConfig
from weevr.model.sub_pipeline import SubPipeline
from weevr.model.thread import Thread

_THREAD: dict[str, Any] = {
    "name": "t",
    "config_version": "2.0",
    "sources": {"a": {"type": "delta", "alias": "db.src"}},
    "target": {"alias": "db.out"},
}


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (
            Thread,
            {**_THREAD, "with": {"c": {"from": "a", "steps": [{"filter": {"expr": "1=1"}}]}}},
        ),
        (SubPipeline, {"from": "a", "steps": [{"filter": {"expr": "1=1"}}]}),
        (EffectiveConfig, {"date_column": "d", "from": "a", "to": "b"}),
    ],
    ids=["thread-with", "sub-pipeline-from", "effective-from"],
)
def test_validation_leaves_its_input_unchanged(model: type[BaseModel], data: dict) -> None:
    before = copy.deepcopy(data)
    model.model_validate(data)
    assert data == before
    # Validating the same dict again gives the same model.
    assert model.model_validate(data) == model.model_validate(before)
