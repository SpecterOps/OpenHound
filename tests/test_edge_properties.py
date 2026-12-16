import pytest

from openhound.core.models.entries import EdgeProperties as PydanticEdgeProperties
from openhound.core.models.entries_dataclass import EdgeProperties


@pytest.mark.parametrize("model", [EdgeProperties, PydanticEdgeProperties])
@pytest.mark.parametrize("traversable", [True, False])
def test_edge_properties_keep_explicit_traversable(model, traversable):
    properties = model(traversable=traversable)

    assert properties.traversable is traversable


@pytest.mark.parametrize("model", [EdgeProperties, PydanticEdgeProperties])
def test_edge_properties_traversable_defaults_to_none(model):
    assert model().traversable is None
