import json
import re
import sys
from html import unescape
from types import SimpleNamespace

import pytest
from mkdocs.commands.build import build
from mkdocs.config import load_config

from openhound.docs.pipeline import CustomCollectorDocs


@pytest.fixture
def rendered_docs(tmp_path, monkeypatch):
    """Generate real pages and render them with Mkdocstrings and snippets."""
    package = tmp_path / "sample_docs_pkg"
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "models.py").write_text(
        '''
from dataclasses import dataclass


@dataclass
class BaseProperties:
    """Base properties.

    Attributes:
        name: Display name from the base model.
        tenant: Tenant from the base model.
    """

    name: str
    tenant: str


@dataclass
class ComputerProperties(BaseProperties):
    """Computer properties.

    Attributes:
        hostname: Hostname from the child model.
        child_field: Child field description.
    """

    hostname: str
    child_field: int


@dataclass
class BaseResource:
    """Base resource.

    Attributes:
        tenant: Internal resource tenant.
    """

    tenant: str


@dataclass
class ComputerResource(BaseResource):
    """Collected computer.

    Attributes:
        hostname: Collected hostname.
    """

    hostname: str
'''.strip()
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    docs_dir = tmp_path / "docs"
    descriptions = tmp_path / "descriptions"
    descriptions.mkdir()
    (descriptions / "SAMPLE_Computer.md").write_text(
        "Node-specific **handwritten** content."
    )
    (descriptions / "SAMPLE_Reference.md").write_text(
        "Edge-specific **handwritten** content."
    )
    asset = {
        "class": "ComputerResource",
        "path": "sample_docs_pkg.models.ComputerResource",
        "node": {
            "kind": "SAMPLE_Computer",
            "icon": "computer",
            "properties": "sample_docs_pkg.models.ComputerProperties",
        },
        "edges": [
            {
                "start": "SAMPLE_Computer",
                "end": "SAMPLE_Computer",
                "kind": "SAMPLE_Reference",
                "description": "References another computer",
                "traversable": False,
            }
        ],
    }
    CustomCollectorDocs("sample", base_docs_dir=docs_dir, assets=[asset]).to_markdown(
        docs_dir
    )
    config_file = tmp_path / "mkdocs.yml"
    config_file.write_text(
        f"""
site_name: Synthetic collector
docs_dir: docs
site_dir: site
plugins:
  - mkdocstrings:
      handlers:
        python:
          paths: [{json.dumps(str(tmp_path))}]
          options:
            docstring_style: google
            show_signature_annotations: true
            show_if_no_docstring: true
            show_source: false
            extensions:
              - griffe_fieldz:
                  object_paths: [sample_docs_pkg.models.ComputerProperties]
                  include_inherited: true
                  add_fields_to: docstring-attributes
markdown_extensions:
  - admonition
  - pymdownx.details
  - pymdownx.superfences
  - tables
  - pymdownx.snippets:
      base_path: [{json.dumps(str(descriptions))}]
      check_paths: true
"""
    )
    # The overview's existing resources.md link is outside these page/content
    # contracts. Leave its MkDocs warning visible; do not mask it with a fake page.
    config = load_config(config_file=str(config_file))
    try:
        build(config)
    finally:
        config.plugins.on_shutdown()
        sys.modules.pop("sample_docs_pkg.models", None)
        sys.modules.pop("sample_docs_pkg", None)
    pages = {
        "asset": "collection/assets/ComputerResource",
        "node": "graph/nodes/SAMPLE_Computer",
        "edge": "graph/edges/SAMPLE_Reference",
    }
    return SimpleNamespace(
        markdown={
            name: (docs_dir / f"{page}.md").read_text() for name, page in pages.items()
        },
        html={
            name: (tmp_path / "site" / page / "index.html").read_text()
            for name, page in pages.items()
        },
    )


def test_generated_templates_reference_models_with_supported_options(rendered_docs):
    for page in ("asset", "node"):
        markdown = rendered_docs.markdown[page]
        assert "::: sample_docs_pkg.models.ComputerProperties" in markdown
        assert "show_docstring_attributes: true" in markdown
        assert "inherited_members: true" in markdown
        assert "members_order: source" in markdown
    assert (
        "::: sample_docs_pkg.models.ComputerResource" in rendered_docs.markdown["asset"]
    )


def _table_rows(html):
    return [
        " ".join(unescape(re.sub("<[^>]+>", " ", row)).split())
        for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", html, re.DOTALL)
    ]


def test_rendered_properties_include_inherited_fields_but_resource_does_not(
    rendered_docs,
):
    for page in ("asset", "node"):
        html = rendered_docs.html[page]
        text_rows = _table_rows(html)
        for field, type_name in (
            ("name", "str"),
            ("tenant", "str"),
            ("hostname", "str"),
            ("child_field", "int"),
        ):
            assert f'id="sample_docs_pkg.models.ComputerProperties.{field}"' in html
            assert any(row.startswith(f"{field} {type_name} ") for row in text_rows)
    resource_html = rendered_docs.html["asset"].split(
        '<a id="sample_docs_pkg.models.ComputerResource"></a>', 1
    )[1]
    assert 'id="sample_docs_pkg.models.ComputerResource.hostname"' in resource_html
    assert 'id="sample_docs_pkg.models.ComputerResource.tenant"' not in resource_html
    assert any(row.startswith("hostname str ") for row in _table_rows(resource_html))


def test_rendered_fields_use_inherited_and_local_docstring_descriptions(rendered_docs):
    for page in ("asset", "node"):
        rows = _table_rows(rendered_docs.html[page])
        for expected in (
            "name str Display name from the base model.",
            "tenant str Tenant from the base model.",
            "hostname str Hostname from the child model.",
            "child_field int Child field description.",
        ):
            assert any(row.startswith(expected) for row in rows)
    assert any(
        row.startswith("hostname str Collected hostname.")
        for row in _table_rows(rendered_docs.html["asset"])
    )


def test_generated_node_and_edge_snippets_render_handwritten_content(rendered_docs):
    for page, kind, label in (
        ("node", "SAMPLE_Computer", "Node"),
        ("edge", "SAMPLE_Reference", "Edge"),
    ):
        assert f'--8<-- "{kind}.md"' in rendered_docs.markdown[page]
        assert f"{label}-specific" not in rendered_docs.markdown[page]
        assert (
            f"{label}-specific <strong>handwritten</strong> content."
            in rendered_docs.html[page]
        )
        assert "--8&lt;--" not in rendered_docs.html[page]


def test_to_markdown_rejects_writes_outside_cli_output_dir(tmp_path):
    docs = CustomCollectorDocs("faker", base_docs_dir=tmp_path, assets=[])

    with pytest.raises(ValueError, match="path traversal attempt"):
        docs.to_markdown(tmp_path.parent / "outside-docs")
