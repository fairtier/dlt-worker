"""What the worker does to dlt at startup (iceberg_stream.apply), undone after."""

from __future__ import annotations

from collections.abc import Iterator

from dlt_worker import iceberg_stream


def patched_dlt() -> Iterator[None]:
    from dlt.common.libs import pyiceberg as dlt_pyiceberg
    from dlt.destinations.impl.filesystem.filesystem import (
        FilesystemClient,
        IcebergLoadFilesystemJob,
    )

    run, merge = IcebergLoadFilesystemJob.run, dlt_pyiceberg.merge_iceberg_table
    followups = FilesystemClient.get_reference_followup_job_requests
    iceberg_stream.apply()
    try:
        yield
    finally:
        IcebergLoadFilesystemJob.run = run
        dlt_pyiceberg.merge_iceberg_table = merge
        FilesystemClient.get_reference_followup_job_requests = followups
        iceberg_stream._original_run = None
