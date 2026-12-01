from types import SimpleNamespace
from typing import ClassVar

import pytest

from openhound.cli import create


class DummyDocs:
    calls: ClassVar[list[tuple]] = []

    def __init__(
        self,
        name,
        base_docs_dir,
        assets,
        sources=None,
        resources=None,
        transformers=None,
    ):
        self.name = name
        self.base_docs_dir = base_docs_dir
        self.assets = assets
        self.sources = sources
        self.resources = resources
        self.transformers = transformers

    def to_markdown(self, output_path):
        self.__class__.calls.append((self.name, self.base_docs_dir, output_path))


@pytest.mark.parametrize(
    "names",
    [("sample",), ("sample", "other")],
    ids=["single-extension-in-base", "multiple-extensions-isolated"],
)
def test_generate_docs_routes_extensions_without_overwriting_each_other(
    tmp_path, monkeypatch, names
):
    class DummyGraphResourceDecorator:
        def __init__(self):
            self.collectors = {
                name: SimpleNamespace(
                    assets=[],
                    sources=[],
                    resources=[],
                    transformers=[],
                )
                for name in names
            }

    extensions = [
        SimpleNamespace(
            name=name,
            module=f"openhound_{name}.main",
            dist=SimpleNamespace(name=f"openhound-{name}"),
        )
        for name in names
    ]

    monkeypatch.setattr(create, "entry_points", lambda group: extensions)

    import griffe

    import openhound.docs.pipeline as pipeline_module

    monkeypatch.setattr(griffe, "load_extensions", lambda ext: ext)
    monkeypatch.setattr(griffe, "load", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        pipeline_module,
        "GraphResourceDecorator",
        DummyGraphResourceDecorator,
    )
    monkeypatch.setattr(pipeline_module, "CustomCollectorDocs", DummyDocs)
    DummyDocs.calls.clear()

    create.generate_docs(tmp_path)

    assert DummyDocs.calls == [
        (
            name,
            tmp_path,
            tmp_path if len(names) == 1 else tmp_path / "sources" / name,
        )
        for name in names
    ]
    assert len({output for _, _, output in DummyDocs.calls}) == len(names)
