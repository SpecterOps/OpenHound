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
    from dataclasses import asdict, dataclass, is_dataclass
    from datetime import datetime
    from importlib.metadata import entry_points

    import altair as alt
    import duckdb
    import marimo as mo
    import polars as pl
    from dlt._workspace.helpers.dashboard.utils.visualization import (
        load_package_status_labels,
    )
    from sqlglot import exp

    from openhound.cli.export import CollectorPipeline
    from openhound.core.app import DEFAULT_LOOKUP_FILE
    from openhound.core.manager import CollectorManager

    return (
        CollectorManager,
        CollectorPipeline,
        DEFAULT_LOOKUP_FILE,
        alt,
        asdict,
        dataclass,
        datetime,
        duckdb,
        entry_points,
        exp,
        is_dataclass,
        load_package_status_labels,
        mo,
        pl,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # OpenHound Collection Explorer

    Explore locally collected OpenHound data, review collection timings, and estimate how many graph nodes each resource may produce. Select a collector to begin.

    Node previews use the installed collector's conversion logic. Results may differ if the collector version has changed since collection.
    """)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Select a collector

    Choose an installed collector to inspect its `<collector>_collect` pipeline stored in `~/.dlt/pipelines`. The dashboard reads existing collection data; it does not start a new collection.
    """)


@app.cell
def _(CollectorManager):
    available_collectors = CollectorManager.from_entrypoint()
    collector_options = {
        collector.name: collector for collector in available_collectors.collectors
    }
    return (collector_options,)


@app.cell
def _(collector_options, mo):
    mo.stop(not collector_options, "No installed collectors found")
    selected_collector = mo.ui.dropdown(
        options=list(collector_options),
        value=next(iter(collector_options)),
        label="Collector",
        full_width=True,
        allow_select_none=False,
    )
    selected_collector
    return (selected_collector,)


@app.cell
def _(CollectorManager, collector_options, entry_points, selected_collector):
    selected_extension = collector_options[selected_collector.value]
    _extension = next(
        entry
        for entry in entry_points(group="openhound.sources")
        if entry.load() is selected_extension
    )
    CollectorManager._load_extension_source(_extension)
    return (selected_extension,)


@app.cell
def _(CollectorPipeline, mo, selected_extension):
    from dlt.pipeline.exceptions import CannotRestorePipelineException

    try:
        collector_pipeline = CollectorPipeline.from_pipeline_name(
            collector=selected_extension,
            pipeline_name=f"{selected_extension.name}_collect",
        )
    except CannotRestorePipelineException:
        # No local pipeline: this collector has never been run here.
        mo.stop(
            True,
            mo.callout(
                f"No collection found for '{selected_extension.name}'. Run the collector first.",
                kind="warn",
            ),
        )
    except ValueError as _exc:
        # The latest run has no load step (e.g. extraction failed): don't render the previews.
        mo.stop(True, mo.callout(f"{_exc}. Run a successful collection first.", kind="warn"))

    # The pipeline state can outlive the collected files (e.g. the output was deleted).
    with collector_pipeline.dataset.destination_client as _client:
        _missing = [
            _table
            for _table, _columns in _client.get_storage_tables(collector_pipeline.tables)
            if not _columns
        ]
    mo.stop(
        bool(_missing),
        mo.callout(
            f"Collected data for '{selected_extension.name}' was not found "
            f"(missing: {', '.join(_missing)}). Run the collector again.",
            kind="warn",
        ),
    )
    dlt_pipeline = collector_pipeline.pipeline
    table_to_asset = collector_pipeline.table_to_asset
    return collector_pipeline, dlt_pipeline, table_to_asset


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
def _(dlt_pipeline, mo, pipeline_duration_chart, pipeline_success):
    trace_title = mo.md(f"## Latest collection run: `{dlt_pipeline.pipeline_name}`")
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
def _(collector_pipeline, mo):
    dlt_dataset = collector_pipeline.dataset
    dataset_tables = collector_pipeline.tables
    mo.stop(not dataset_tables, f"Schema '{collector_pipeline.schema.name}' has no resource (tables)")
    selected_table = mo.ui.dropdown(
        options=dataset_tables,
        value=dataset_tables[0],
        label="Resource",
        full_width=True,
        allow_select_none=False,
    )
    return dlt_dataset, selected_table


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Resources and estimated nodes

    Resource row counts cover the currently stored dataset. For resources whose asset decorator declares a node, each row contributes one estimated node.

    These are estimates, not conversion results: filtering, validation, and duplicate node IDs can change the final count. Registered assets with no node declaration contribute zero estimated nodes.
    """)


@app.cell
def _(collector_pipeline, mo, pl, selected_extension):
    _row_counts = {}
    _count_error = None
    try:
        _row_counts = dict(
            collector_pipeline.dataset.row_counts(
                table_names=collector_pipeline.tables
            ).fetchall()
        ) if collector_pipeline.tables else {}
    except Exception as _exc:  # noqa: BLE001 - keep the dashboard usable if the destination is unavailable
        _count_error = str(_exc)

    _rows = []
    for _table in collector_pipeline.tables:
        _asset = collector_pipeline.table_to_asset.get(_table)
        _mapped = _asset in selected_extension.asset_nodes
        _node = collector_pipeline.node_tables.get(_table)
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

    Choose a resource table from the selected collector's collection to inspect.
    """)


@app.cell
def _(collector_pipeline, mo, selected_extension, selected_table):
    context_message = (
        f"Inspecting `{collector_pipeline.schema.name}.{selected_table.value}`."
        if selected_table.value
        else "Select a resource table to inspect collected resources."
    )
    data_filters = mo.vstack(
        [
            mo.hstack(
                [selected_table, mo.stat(value=selected_extension.name, label="Collector")],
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
def _(dlt_dataset, exp, pl, selected_table):
    # Sample up to the slider's maximum (100 rows) uniformly over the whole table.
    # DuckDB's reservoir sample runs at the destination, so only 100 rows are held.
    _name = exp.to_identifier(selected_table.value, quoted=True).sql("duckdb")
    _table = dlt_dataset.query(f"SELECT * FROM {_name} USING SAMPLE 100 ROWS").arrow()
    table_df = pl.from_arrow(_table) if _table is not None else pl.DataFrame()
    return (table_df,)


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
        # Unmapped tables are present with a None value, so check the value, not the key.
        table_to_asset.get(selected_table.value) is None,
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
