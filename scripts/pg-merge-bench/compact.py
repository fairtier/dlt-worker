"""iceberg-maintenance's own compaction, aimed at one table of the bench.

Runs inside the iceberg-maintenance image (spike.sh mounts this directory at
/bench), so the files the merge spike meets are the ones a box's nightly job
leaves behind: 128 MiB Arrow chunks, one data file each.

    python /bench/compact.py <namespace.table>

The catalog here runs without authentication, so the catalog is built
directly instead of through the job's OAuth client; everything else is the
job's code: its gates (delete files, manifests PyIceberg cannot decode), its
streamed rewrite, its commit. Gates are tuned by the usual environment
variables (SMALL_FILE_MAX_BYTES and the rest, see its config.py); spike.sh
sets them so that the bench's ~9 MB files count as small.

Prints one ``COMPACT`` JSON line with the outcome and the table's files
before and after.
"""

from __future__ import annotations

import json
import os
import sys


def main() -> int:
    # The iceberg-maintenance image's own package, not a dependency here.
    from iceberg_maintenance import maintenance  # ty: ignore[import-not-found]
    from iceberg_maintenance.config import load_config  # ty: ignore[import-not-found]
    from pyiceberg.catalog import load_catalog

    cfg = load_config()
    catalog = load_catalog(
        "bench", type="rest", uri=cfg.catalog_uri, warehouse=cfg.warehouse
    )
    name = sys.argv[1]
    table = catalog.load_table(name)

    def files() -> dict[str, int]:
        tasks = list(table.scan().plan_files())
        return {
            "files": len(tasks),
            "bytes": sum(t.file.file_size_in_bytes for t in tasks),
            "delete_files": len({d.file_path for t in tasks for d in t.delete_files}),
        }

    before = files()
    outcome = maintenance.compact_table(table, maintenance.direct_s3_io(cfg), cfg)
    table = catalog.load_table(name)
    print(
        "COMPACT "
        + json.dumps(
            {
                "table": name,
                "outcome": outcome.kind,
                "message": outcome.message,
                "before": before,
                "after": files(),
                "rewrite_chunk_bytes": cfg.rewrite_chunk_bytes,
                "small_file_max_bytes": int(
                    os.environ.get("SMALL_FILE_MAX_BYTES", "0")
                ),
            }
        ),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
