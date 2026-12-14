from importlib.metadata import PackageNotFoundError, version

import meteorjson
import orjson
import pytest
from dlt.common import json


def test_dlt_uses_meteorjson():
    with pytest.raises(PackageNotFoundError):
        version("orjson")

    assert orjson.dumps is meteorjson.dumps
    assert orjson.loads is meteorjson.loads
    assert json._impl_name == "orjson"
    assert json.dumpb.__globals__["orjson"].dumps is meteorjson.dumps

    data = {"name": "OpenHound", "values": [1, True, None]}
    assert json.loadb(json.dumpb(data)) == data
