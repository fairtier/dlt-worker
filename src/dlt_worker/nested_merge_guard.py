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

Not caught: a table that merge created has the column, so going to append or
replace and back to merge passes here, and does duplicate nested rows.
"""

from __future__ import annotations

from typing import Any


class NestedMergeError(Exception):
    """The run was not started, because merge would duplicate nested rows."""


def check(pipeline: Any, source: Any) -> None:
    """Raise if merging ``source`` would hit nested rows merge can't find."""
    from pyiceberg.exceptions import NoSuchNamespaceError

    client = pipeline.destination_client()
    naming = client.schema.naming
    prefixes = tuple(
        f"{naming.normalize_table_identifier(resource.table_name)}{naming.PATH_SEPARATOR}"
        for resource in _resources(source)
        if isinstance(resource.table_name, str)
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
            columns = catalog.load_table(identifier).schema().column_names
            if parent_id in columns and root_id not in columns:
                unmergeable.append(".".join(identifier))
    if unmergeable:
        raise NestedMergeError(_message(sorted(unmergeable)))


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
