# /// script
# requires-python = ">=3.14"
# dependencies = [
#     "marimo>=0.26.0",
# ]
# ///

import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")


@app.cell
def _():
    from pathlib import Path
    from dlt._workspace.cli.utils import list_local_pipelines
    from dlt._workspace.helpers.dashboard.utils.pipeline import get_pipeline
    from dlt._workspace.helpers.dashboard.utils.visualization import (
        load_package_status_labels,
    )
    from dataclasses import asdict, dataclass, is_dataclass
    from datetime import datetime
    from openhound.core.app import DEFAULT_LOOKUP_FILE
    from openhound.core.manager import CollectorManager
    import altair as alt
    import duckdb
    import marimo as mo
    import polars as pl
    import os

    return (
        CollectorManager,
        DEFAULT_LOOKUP_FILE,
        Path,
        alt,
        asdict,
        dataclass,
        datetime,
        duckdb,
        get_pipeline,
        is_dataclass,
        list_local_pipelines,
        load_package_status_labels,
        mo,
        os,
        pl,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # OpenHound Collection Explorer

    Explore locally collected OpenHound data, review collection timings, and estimate how many graph nodes each resource may produce. Select a collection pipeline to begin.

    Node previews use the installed collector's conversion logic. Results may differ if the collector version has changed since collection.
    """)


@app.cell
def _(Path):
    DEFAULT_PIPELINE_PATH = Path("~/.dlt/pipelines").expanduser()
    return (DEFAULT_PIPELINE_PATH,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Select a collection

    Choose a collection pipeline stored in `~/.dlt/pipelines`. The dashboard reads existing collection data; it does not start a new collection.
    """)


@app.cell
def _(DEFAULT_PIPELINE_PATH, list_local_pipelines, mo):
    dlt_pipeline_dir, all_dlt_pipelines, _ = list_local_pipelines(DEFAULT_PIPELINE_PATH)
    collect_pipelines = [
        pipeline["name"]
        for pipeline in all_dlt_pipelines
        if pipeline["name"].endswith("collect")
    ]
    mo.stop(not collect_pipelines, "No collect pipelines found")
    selected_pipeline = mo.ui.dropdown(
        options=collect_pipelines,
        value=collect_pipelines[0],
        label="Collect pipeline",
        full_width=True,
        allow_select_none=False,
    )
    selected_pipeline
    return (selected_pipeline,)


@app.cell
def _(DEFAULT_PIPELINE_PATH, get_pipeline, mo, selected_pipeline):
    # TODO: This has to be modified to utils.pipeline() when updating to the latest version of DLT dashboards
    mo.stop(not selected_pipeline.value, "Select a pipeline to continue")
    dlt_pipeline = get_pipeline(selected_pipeline.value, DEFAULT_PIPELINE_PATH)
    return (dlt_pipeline,)


@app.cell
def _(dataclass, datetime, dlt_pipeline, pl):
    last_trace = dlt_pipeline.last_trace

    pipeline_success = True
    all_traces = []

    @dataclass
    class TraceStep:
        name: str
        started_at: datetime
        finished_at: datetime
        duration_ms: float
        pipeline: str = "last"

    for step in last_trace.steps:
        if step.step_exception is not None:
            pipeline_success = False

        if not step.step == "run":
            all_traces.append(
                TraceStep(
                    name=step.step,
                    started_at=step.started_at,
                    finished_at=step.finished_at,
                    duration_ms=(step.finished_at - step.started_at).total_seconds()
                    * 1000,
                )
            )
    traces_df = pl.DataFrame(all_traces)
    return last_trace, pipeline_success, traces_df


@app.cell
def _(last_trace, load_package_status_labels):
    _ = load_package_status_labels(last_trace)


@app.cell
def _(alt, mo, traces_df):
    pipeline_duration_chart = mo.ui.altair_chart(
        alt.Chart(traces_df)
        .mark_bar()
        .encode(
            x=alt.X("duration_ms", title="Duration (ms)"),
            y=alt.Y("pipeline", title=None),
            color=alt.Color("name", title="Step"),
            tooltip=["name", "duration_ms", "started_at", "finished_at"],
        ).properties(height=40, width="container")
    )
    return (pipeline_duration_chart,)


@app.cell
def _(
    dlt_pipeline,
    mo,
    pipeline_duration_chart,
    pipeline_success,
    selected_pipeline,
):
    trace_title = mo.md(f"## Latest collection run: `{selected_pipeline.value}`")
    pipeline_destination = mo.stat(
        value=dlt_pipeline.destination.destination_type, label="Destination"
    )
    pipeline_status = mo.stat(
        value="Success" if pipeline_success else "Failed", label="Status"
    )
    last_dataset = mo.stat(value=dlt_pipeline.dataset_name, label="Dataset")
    pipeline_basic_state = mo.hstack(
        [pipeline_status, last_dataset, pipeline_destination], gap="2rem"
    )
    pipeline_basic_stats = mo.vstack(
        [
            trace_title,
            mo.md("Status and timings describe the latest recorded pipeline execution. The chart shows time spent extracting, normalizing, and loading collection data—not preprocessing or OpenGraph conversion."),
            pipeline_basic_state,
            pipeline_duration_chart,
        ]
    )
    pipeline_basic_stats


@app.cell
def _(dlt_pipeline, mo):
    # Available schemas
    mo.stop(not dlt_pipeline.schema_names, "Selected pipeline has no schemas")
    selected_schema = mo.ui.dropdown(
        options=dlt_pipeline.schema_names,
        value=dlt_pipeline.schema_names[0],
        label="Dataset schema",
        full_width=True,
        allow_select_none=False,
    )
    return (selected_schema,)


@app.cell(hide_code=True)
def _(mo, selected_schema):
    mo.vstack([
        mo.md("### Dataset schema\n\nChoose the schema to use for resource counts and previews."),
        selected_schema,
    ])


@app.cell
def _(dlt_pipeline, mo, selected_schema):
    # Load the dataset based on the selected schema
    dlt_dataset = dlt_pipeline.dataset(schema=selected_schema.value)

    # Available tables for schema, excluding the built in _dlt tables
    dataset_tables = [
        table for table in dlt_dataset.tables if not table.startswith("_dlt")
    ]
    mo.stop(not dataset_tables, f"Schema '{selected_schema.value}' has no resource (tables)")
    selected_table = mo.ui.dropdown(
        options=dataset_tables,
        value=dataset_tables[0],
        label="Resource",
        full_width=True,
        allow_select_none=False,
    )
    return dataset_tables, dlt_dataset, selected_table


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Resources and estimated nodes

    Resource row counts cover the currently stored dataset. For resources whose asset decorator declares a node, each row contributes one estimated node.

    These are estimates, not conversion results: filtering, validation, and duplicate node IDs can change the final count. Registered assets with no node declaration contribute zero estimated nodes.
    """)


@app.cell
def _(dataset_tables, dlt_dataset, mo, pl, selected_extension, table_to_asset):
    _row_counts = {}
    _count_error = None
    try:
        _row_counts = {
            _row["table_name"]: _row["row_count"]
            for _row in dlt_dataset.row_counts(table_names=dataset_tables).arrow().to_pylist()
        }
    except Exception as _exc:  # noqa: BLE001 - keep the dashboard usable if the destination is unavailable
        _count_error = str(_exc)

    _rows = []
    for _table in dataset_tables:
        _asset = table_to_asset.get(_table)
        _mapped = _asset in selected_extension.asset_nodes
        _node = selected_extension.asset_nodes.get(_asset)
        _count = _row_counts.get(_table)
        _rows.append({
            "Resource": _table,
            "Node declared": ("Yes" if _node is not None else "No") if _mapped else "Unmapped",
            "Node kind": _node.kind if _node is not None else None,
            "Resource rows": _count,
            "Estimated nodes": (_count if _node is not None else 0) if _mapped else None,
        })

    resource_node_metrics = pl.DataFrame(_rows, schema={
        "Resource": pl.String,
        "Node declared": pl.String,
        "Node kind": pl.String,
        "Resource rows": pl.Int64,
        "Estimated nodes": pl.Int64,
    })
    _partial = any(_row["Estimated nodes"] is None for _row in _rows)
    _estimated = sum(_row["Estimated nodes"] or 0 for _row in _rows)
    mo.vstack([
        mo.hstack([
            mo.stat(value=sum(_row["Node declared"] == "Yes" for _row in _rows), label="Node-producing resources"),
            mo.stat(value=f"{_estimated:,}", label="Partial estimate" if _partial else "Estimated nodes"),
        ]),
        mo.ui.table(resource_node_metrics, selection=None),
        mo.callout(f"Resource row counts unavailable: {_count_error}", kind="warn") if _count_error else mo.md(""),
    ])


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Inspect a collected resource

    Choose a resource table in the selected schema to inspect. The dashboard matches an installed OpenHound extension using the schema name, falling back to the dataset name.
    """)


@app.cell
def _(matched_extension_stat, mo, selected_schema, selected_table):
    context_message = (
        f"Inspecting `{selected_schema.value}.{selected_table.value}`."
        if selected_schema.value and selected_table.value
        else "Select a schema and table to inspect collected resources."
    )
    data_filters = mo.vstack(
        [
            mo.hstack(
                [selected_table, matched_extension_stat],
                gap=1,
                widths="equal",
            ),
            mo.md(context_message),
        ],
        gap=1,
    )
    data_filters


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Choose a preview sample

    Choose how many randomly sampled rows to inspect, up to 100. The same sample is used for both the collected-row and node previews. Changing the sample size does not affect the node estimates above.
    """)


@app.cell
def _(dlt_dataset, dlt_pipeline, os, pl, selected_table):
    last_load_info = dlt_pipeline.last_trace.last_load_info.asdict()
    last_fs_destination = last_load_info["destination_displayable_credentials"]
    os.environ["BUCKET_URL"] = last_fs_destination
    table_df = pl.from_arrow(
        dlt_dataset.table(selected_table.value).arrow()
    )   
    return (table_df,)


@app.cell
def _(CollectorManager):
    available_collectors = CollectorManager.from_entrypoint(load_sources=True)
    collector_options = {
        collector.name: collector for collector in available_collectors.collectors
    }
    return (collector_options,)


@app.cell
def _(collector_options, dlt_pipeline, mo, selected_schema):
    matched_extension_name = None
    extension_name = (
        selected_schema.value
        if selected_schema.value in collector_options
        else dlt_pipeline.dataset_name
    )

    if extension_name not in collector_options:
        matched_extension_stat = mo.callout(
            f"No loaded extension matches schema `{selected_schema.value}` or dataset `{dlt_pipeline.dataset_name}`.",
            kind="warn",
        )
    else:
        matched_extension_name = extension_name
        matched_extension_stat = mo.stat(
            value=matched_extension_name,
            label="Matched extension",
            caption="Matched from dataset schema",
        )
    return matched_extension_name, matched_extension_stat


@app.cell
def _(mo, table_df):
    mo.stop(table_df.height == 0, "Selected table has no rows")
    max_sample_count = min(100, table_df.height)
    sample_count = mo.ui.slider(
        start=1,
        stop=max_sample_count,
        label=f"Sample count (max {max_sample_count})",
        value=min(20, max_sample_count),
    )
    return (sample_count,)


@app.cell
def _(mo, sample_count):
    mo.hstack([sample_count], widths="equal")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Collected resource rows

    These rows show the resource data stored by the collection pipeline, before OpenGraph conversion.
    """)


@app.cell
def _(mo, sample_count, table_df):
    mo.stop(not sample_count.value, "Select a sample count")
    mo.stop(table_df.height == 0, "Selected table has no rows")
    sample_df = table_df.sample(n=min(sample_count.value, table_df.height))
    sample_df
    return (sample_df,)


@app.cell
def _(collector_options, matched_extension_name, mo):
    mo.stop(not matched_extension_name, "No loaded extension matches the selected schema")
    selected_extension = collector_options[matched_extension_name]
    return (selected_extension,)


@app.cell
def _(dlt_pipeline, selected_extension, selected_schema):
    extension_dlt_resources = selected_extension.dlt_resources
    _schema = dlt_pipeline.schemas[selected_schema.value]
    _resource_assets = {
        resource.name: resource.validator.model
        for resource in extension_dlt_resources
        if resource.validator and resource.validator.model in selected_extension.assets
    }
    _table_assets = {
        _schema.naming.normalize_table_identifier(resource.table_name): resource.validator.model
        for resource in extension_dlt_resources
        if resource.validator and resource.validator.model in selected_extension.assets
        and isinstance(resource.table_name, str)
    }
    table_to_asset = {
        _table: _resource_assets.get(_details.get("resource"), _table_assets.get(_table))
        for _table, _details in _schema.tables.items()
    }
    return (table_to_asset,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### OpenGraph node preview

    Each sampled row is validated against its registered asset model and converted using `as_node`. Rows that produce no node are omitted. Node properties appear as `prop_*` columns. Edges are not shown.
    """)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    **Lookup requirements:** Some collectors require preprocessed lookup data to resolve node properties. Run preprocessing for the collection first and launch this dashboard from the directory containing the corresponding `lookup.duckdb`. Row counts and raw previews do not require lookup data.
    """)


@app.cell
def _(DEFAULT_LOOKUP_FILE, duckdb, mo, selected_extension):
    lookup_session = None
    if selected_extension.lookup_factory:
        if DEFAULT_LOOKUP_FILE.exists():
            lookup_client = duckdb.connect(str(DEFAULT_LOOKUP_FILE), read_only=True)
            lookup_session = selected_extension.lookup_factory(lookup_client)
        else:
            mo.callout(
                f"Lookup file `{DEFAULT_LOOKUP_FILE}` was not found. Node preview will still run, but lookup-backed properties may fail.",
                kind="warn",
            )
    return (lookup_session,)


@app.cell
def _(
    asdict,
    is_dataclass,
    lookup_session,
    mo,
    pl,
    sample_df,
    selected_table,
    table_to_asset,
):
    mo.stop(
        selected_table.value not in table_to_asset,
        f"Selected table '{selected_table.value}' is not mapped to an OpenHound asset",
    )

    def node_to_dict(node):
        if hasattr(node, "model_dump"):
            return node.model_dump(mode="json")
        if is_dataclass(node):
            return asdict(node)
        return dict(node)

    def as_node_preview(row, model):
        parsed_model = model.model_validate(row)
        parsed_model._lookup = lookup_session
        parsed_model._extras = {}
        node = parsed_model.as_node
        if node is None:
            return None

        node_dict = node_to_dict(node)
        properties = node_dict.pop("properties", {}) or {}
        return {**node_dict, **{f"prop_{key}": value for key, value in properties.items()}}

    node_preview_rows = [
        preview_row
        for preview_row in [
            as_node_preview(row, table_to_asset[selected_table.value])
            for row in sample_df.iter_rows(named=True)
        ]
        if preview_row is not None
    ]

    as_node_df = pl.DataFrame(node_preview_rows)
    as_node_df


if __name__ == "__main__":
    app.run()
