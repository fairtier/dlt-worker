"""Refuse to merge into nested tables that append or replace filled.

dlt puts a list inside a row into a table of its own (``orders__items``) and
merges that table on ``_dlt_id``. Under merge the ID of a nested row follows from
the primary key of its root row, so loading the row again finds it. Under append
and replace it follows from a random ID. A merge can't find those rows: it adds
the new ones next to them, for good.

dlt fails such a switch today, but only by accident and too late: merge also adds
a required ``_dlt_root_id`` column, which Iceberg can't add to a table with rows.
By then the root table is merged, its old nested rows belong to no row any more,
and the package left waiting fails every later run, append and replace included.
Making the column optional would only let the duplicates in.

So the tables are checked before dlt reads the source, when refusing leaves
nothing behind. The catalog is asked and not dlt's schema, which doesn't know the
tables of another pipeline or of a lost state.

A table that merge created has the column, and append and replace can fill it
later. Nothing in such a row shows where it came from: a random ID looks like any
other. So append and replace leave ``_dlt_root_id`` empty (``iceberg_stream``), and
a row without one is a row merge can't find. The mark is in the row and not in a
table property because it is then written with the row or not at all, goes when
the row goes, and survives a rebuild of the table.

Not caught: rows that worker 0.20.1 or older appended to a table merge created.
Their ``_dlt_root_id`` is filled.
"""

from __future__ import annotations

from typing import Any


class NestedMergeError(Exception):
    """The run was not started, because merge would duplicate nested rows."""


def merging_resources(source: Any, pipeline_disposition: Any = None) -> list[Any]:
    """The resources of ``source`` that will merge.

    ``pipeline_disposition`` is what ``pipeline.run(write_disposition=...)``
    is given, which overrides every resource's own; ``None`` when run() gets
    none and each resource keeps its own (rest_api, where the pipeline's
    disposition is a resource default and a resource may override it).
    """
    resources = _resources(source)
    if pipeline_disposition is not None:
        disposition = (
            pipeline_disposition["disposition"]
            if isinstance(pipeline_disposition, dict)
            else pipeline_disposition
        )
        return resources if disposition == "merge" else []
    return [r for r in resources if r.write_disposition_shorthand == "merge"]


def check(pipeline: Any, resources: list[Any]) -> None:
    """Raise if merging ``resources`` would hit nested rows merge can't find.

    Only the tables of the given resources are checked: a resource that
    appends next to one that merges may fill its nested tables as it likes.
    """
    from pyiceberg.exceptions import NoSuchNamespaceError

    named = [r for r in resources if isinstance(r.table_name, str)]
    if not named:
        return
    client = _destination_client(pipeline)
    naming = client.schema.naming
    prefixes = tuple(
        f"{naming.normalize_table_identifier(resource.table_name)}{naming.PATH_SEPARATOR}"
        for resource in named
    )
    catalog = client.get_open_table_catalog("iceberg")
    try:
        tables = catalog.list_tables(client.dataset_name)
    except NoSuchNamespaceError:
        return

    parent_id = naming.normalize_identifier("_dlt_parent_id")
    root_id = naming.normalize_identifier("_dlt_root_id")
    unmergeable = []
    for identifier in tables:
        if identifier[-1].startswith(prefixes):
            table = catalog.load_table(identifier)
            columns = table.schema().column_names
            if parent_id in columns and (
                root_id not in columns or _has_empty(table, root_id)
            ):
                unmergeable.append(".".join(identifier))
    if unmergeable:
        raise NestedMergeError(_message(sorted(unmergeable)))


def _destination_client(pipeline: Any) -> Any:
    """The pipeline's destination client, also before it has a schema.

    The guard runs before dlt has read the source, so a new pipeline (or one
    whose state was lost) has no schema yet. dlt's ``destination_client()``
    then makes one named exactly like the pipeline, which fails for any name
    that isn't a Python identifier (``merge-check``, ``Orders 2024``), and every
    run of such a pipeline with merge failed before it started. A run itself
    names such a schema after the pipeline name normalized
    (``make_schema_with_default_name`` in ``dlt.extract.extract``), so the guard
    normalizes it too; the name affects neither the naming nor the dataset. Only naming and
    the dataset are read from it, and it is not kept.
    """
    if pipeline.default_schema_name:
        return pipeline.destination_client()

    from dlt.common.configuration import inject_section
    from dlt.common.configuration.specs.config_section_context import (
        ConfigSectionContext,
    )
    from dlt.common.schema import Schema
    from dlt.common.schema.utils import normalize_schema_name

    # Pipeline.destination_client() of dlt 1.34 step by step, with private
    # methods (_maybe_destination_capabilities, _get_destination_clients):
    # re-diff on a dlt bump. The tests of an unnamed-identifier merge fail if
    # they move.
    section = ConfigSectionContext(
        pipeline_name=pipeline.pipeline_name,
        sections=(),
        merge_style=ConfigSectionContext.prefer_existing,
    )
    with inject_section(section):
        with pipeline._maybe_destination_capabilities():
            schema = Schema(normalize_schema_name(pipeline.pipeline_name))
        return pipeline._get_destination_clients(schema)[0]


def _has_empty(table: Any, column: str) -> bool:
    """Whether a live row has no value in ``column``. Files whose statistics
    count no empty values are not read."""
    scan = table.scan(
        row_filter=f"{column} IS NULL", selected_fields=(column,), limit=1
    )
    return any(batch.num_rows for batch in scan.to_arrow_batch_reader())


def _resources(source: Any) -> list[Any]:
    """The resources of what ``_build_source`` returns: a source, one resource
    or a list of them."""
    if isinstance(source, list):
        return source
    if hasattr(source, "selected_resources"):
        return list(source.selected_resources.values())
    return [source]


def _message(tables: list[str]) -> str:
    """What the customer reads. Dropping the tables is not offered: an
    incremental pipeline would load only what is new into the empty ones."""
    return (
        "Stopped before the merge, because this pipeline cannot be switched"
        " to merge. Its data has lists inside rows, which are kept in tables of"
        f" their own ({', '.join(tables)}). Append and replace fill those tables"
        " in a way that merge cannot match, so each updated row would keep its old"
        " list entries next to the new ones. Nothing was merged."
        " To keep using these tables, set the pipeline back to append or replace."
        " To use merge, create a new pipeline that uses merge from its first run"
        " and writes to a new dataset. It loads everything from the source again,"
        " so the first run can take long, and rows the source no longer has stay"
        " only in the old tables. Keep those until you have compared the two."
        " Doing one run with replace and then switching to merge does not help."
    )
