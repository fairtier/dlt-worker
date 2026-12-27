"""Writes the source data and reads what dbt built, with each reader in turn.

Run by run.sh inside a container on the compose network, under `uv run`
with the reader's own version (`--with duckdb==1.5.5` and so on).

    readers.py setup                 raw.src batch 1 and raw.floats
    readers.py batch N               raw.src batch N (see BATCHES)
    readers.py repartition COLS      every model table to PARTITIONED BY (COLS)
    readers.py read duckdb|pyiceberg|duckflight [--deleted-1]
    readers.py pyiceberg-delete      PyIceberg deletes id 1 from every model
    readers.py row-groups NS.T ...   the tables carry the worker's row-group size
    readers.py heads                 each model's head snapshot id, one per line
    readers.py compacted [--deleted-1] ID ...  maintenance's swap is one `replace`
                                     on top of the heads `heads` printed

`read` prints one line per model and exits 1 if any differs from what the
source says the model must hold.
"""

from __future__ import annotations

import sys

CATALOG = "http://lakekeeper:8181/catalog"
TOKEN_URL = "http://token:8080/token"
MODELS = ("inc_delete_insert", "inc_merge")
MARTS = "main_marts"

# Batch 1-3 add 300 new ids each; batch 4 changes every id divisible by 7,
# which sits in data files written under all three partition specs.
BATCHES = {
    1: "SELECT i, i % 4, i % 3, i, 1 FROM range(1, 301) t(i)",
    2: "SELECT i, i % 4, i % 3, i, 2 FROM range(301, 601) t(i)",
    3: "SELECT i, i % 4, i % 3, i, 3 FROM range(601, 901) t(i)",
}


def expected(deleted_1: bool) -> tuple[int, int, int]:
    """(rows, distinct ids, sum of v) after batch 4."""
    ids = [i for i in range(1, 901) if not (deleted_1 and i == 1)]
    total = sum(i + 1000 if i % 7 == 0 else i for i in ids)
    return len(ids), len(ids), total


def duck():
    import duckdb

    con = duckdb.connect()
    for ext in ("iceberg", "httpfs", "avro"):
        con.execute(f"INSTALL {ext}; LOAD {ext}")
    con.execute(
        f"CREATE SECRET (TYPE iceberg, CLIENT_ID 'local', CLIENT_SECRET 'local', "
        f"OAUTH2_SERVER_URI '{TOKEN_URL}')"
    )
    con.execute(f"ATTACH 'demo' AS lake (TYPE iceberg, ENDPOINT '{CATALOG}')")
    return con


def catalog():
    from pyiceberg.catalog import load_catalog

    return load_catalog(
        "lake",
        type="rest",
        uri=CATALOG,
        warehouse="demo",
        credential="local:local",
        **{
            "oauth2-server-uri": TOKEN_URL,
            "header.X-Iceberg-Access-Delegation": "vended-credentials",
        },
    )


def setup() -> None:
    import math

    import pyarrow as pa

    con = duck()
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.raw")
    con.execute(
        "CREATE TABLE lake.raw.src (id INTEGER, g INTEGER, h INTEGER, v INTEGER, "
        "batch INTEGER)"
    )
    con.execute(f"INSERT INTO lake.raw.src {BATCHES[1]}")
    # Written by PyIceberg, so by pyarrow: no NaN count in the statistics.
    cat = catalog()
    floats = pa.table({"x": pa.array([1.0, 2.0, math.nan, 3.0, math.nan])})
    cat.create_table("raw.floats", schema=floats.schema).append(floats)


def batch(n: int) -> None:
    con = duck()
    if n in BATCHES:
        con.execute(f"INSERT INTO lake.raw.src {BATCHES[n]}")
    elif n == 4:
        con.execute("UPDATE lake.raw.src SET v = v + 1000, batch = 4 WHERE id % 7 = 0")
    else:
        raise SystemExit(f"no batch {n}")


def repartition(cols: str) -> None:
    con = duck()
    for m in MODELS:
        con.execute(f"ALTER TABLE lake.{MARTS}.{m} SET PARTITIONED BY ({cols})")


def pyiceberg_delete() -> None:
    cat = catalog()
    for m in MODELS:
        cat.load_table(f"{MARTS}.{m}").delete("id == 1")


def row_groups(tables: list[str]) -> int:
    """The worker's macro gave each table its row-group size."""
    cat = catalog()
    bad = 0
    for name in tables:
        got = cat.load_table(name).properties.get("write.parquet.row-group-size")
        bad += not got
        print(f"{name}: write.parquet.row-group-size={got}", "ok" if got else "MISSING")
    return 1 if bad else 0


def heads() -> None:
    cat = catalog()
    for m in MODELS:
        head = cat.load_table(f"{MARTS}.{m}").current_snapshot()
        print(head.snapshot_id if head else "none")


def compacted(deleted_1: bool, before: list[str]) -> int:
    """Each model's head is one `replace` snapshot that changed no row.

    The swap of iceberg-maintenance 0.15.0 was a `delete` that emptied the
    table and then an `append`: a snapshot to time-travel to with no rows,
    and an append that incremental readers take for new data.
    """
    from pyiceberg.manifest import DataFileContent, ManifestContent

    cat = catalog()
    want = expected(deleted_1)
    bad = 0
    if len(before) != len(MODELS):
        raise SystemExit(f"want {len(MODELS)} head ids from `heads`, got {before}")
    for m, read in zip(MODELS, before, strict=True):
        table = cat.load_table(f"{MARTS}.{m}")
        head = table.current_snapshot()
        assert head is not None and head.summary is not None
        problems = []
        if head.summary.operation.value != "replace":
            problems.append(f"head operation {head.summary.operation.value}")
        if head.summary.get("iceberg-maintenance.compacted") != "true":
            problems.append("head is not maintenance's")
        # From the manifests, not PyIceberg's matching of deletes to files,
        # which misses some of DuckDB's.
        if any(
            mf.content != ManifestContent.DATA
            or any(
                e.data_file.content != DataFileContent.DATA
                for e in mf.fetch_manifest_entry(table.io)
            )
            for mf in head.manifests(table.io)
        ):
            problems.append("head still has delete files")
        empty = [
            s.snapshot_id
            for s in table.metadata.snapshots
            if table.scan(snapshot_id=s.snapshot_id).to_arrow().num_rows == 0
        ]
        if empty:
            problems.append(f"snapshots with no rows: {empty}")
        parent = head.parent_snapshot_id
        if str(parent) != read:
            problems.append(
                f"parent {parent} is not the head before maintenance, {read}"
            )
        if parent is None:
            problems.append("head has no parent")
        else:
            t = table.scan(snapshot_id=parent).to_arrow()
            ids = t.column("id").to_pylist()
            got = (len(ids), len(set(ids)), sum(t.column("v").to_pylist()))
            if got != want:
                problems.append(f"parent holds rows={got[0]} sum={got[2]}")
        bad += bool(problems)
        print(
            f"{m:18} head {head.summary.operation.value}, parent {parent}, "
            f"{len(table.metadata.snapshots)} snapshots "
            f"{'ok' if not problems else 'WRONG: ' + '; '.join(problems)}"
        )
    return 1 if bad else 0


def stats_duckdb(con, table: str) -> tuple[int, int, int]:
    row = con.execute(
        f"SELECT count(*), count(DISTINCT id), coalesce(sum(v), 0) FROM {table}"
    ).fetchone()
    assert row is not None
    return int(row[0]), int(row[1]), int(row[2])


def read(engine: str, deleted_1: bool) -> int:
    want = expected(deleted_1)
    if engine == "duckdb":
        import duckdb

        con = duck()
        label = f"DuckDB {duckdb.__version__}"

        def stats(m: str) -> tuple[int, int, int]:
            return stats_duckdb(con, f"lake.{MARTS}.{m}")

        nan = con.execute(f"SELECT * FROM lake.{MARTS}.nan_filter").fetchone()
    elif engine == "pyiceberg":
        import pyiceberg

        cat = catalog()
        label = f"PyIceberg {pyiceberg.__version__}"

        def stats(m: str) -> tuple[int, int, int]:
            table = cat.load_table(f"{MARTS}.{m}")
            # Rill's DuckDB 1.5 reads no v3 deletion vectors.
            if table.format_version != 2:
                raise RuntimeError(f"format version {table.format_version}, not 2")
            t = table.scan().to_arrow()
            ids = t.column("id").to_pylist()
            return len(ids), len(set(ids)), sum(t.column("v").to_pylist())

        n = cat.load_table(f"{MARTS}.nan_filter").scan().to_arrow().to_pylist()[0]
        nan = (n["above_100"], n["nans"])
    elif engine == "duckflight":
        from adbc_driver_flightsql import dbapi  # ty: ignore[import-not-found]

        con = dbapi.connect("grpc://duckflight:31337")
        label = "DuckFlight"

        def stats(m: str) -> tuple[int, int, int]:
            cur = con.cursor()
            cur.execute(
                f"SELECT count(*), count(DISTINCT id), coalesce(sum(v), 0) "
                f"FROM lake.{MARTS}.{m}"
            )
            row = cur.fetchone()
            assert row is not None
            return int(row[0]), int(row[1]), int(row[2])

        cur = con.cursor()
        cur.execute("SELECT version()")
        label += f" ({cur.fetchone()[0]})"  # type: ignore[index]
        cur.execute(f"SELECT * FROM lake.{MARTS}.nan_filter")
        nan = cur.fetchone()
    else:
        raise SystemExit(f"unknown reader {engine}")

    bad = 0
    for m in MODELS:
        try:
            got = stats(m)
        except Exception as exc:  # noqa: BLE001 -- a reader that fails is a finding
            print(f"{label:28} {m:18} FAILS: {str(exc).splitlines()[0][:160]}")
            bad += 1
            continue
        ok = got == want
        bad += not ok
        print(
            f"{label:28} {m:18} rows={got[0]} ids={got[1]} sum={got[2]}"
            f" {'ok' if ok else f'WRONG, want rows={want[0]} sum={want[2]}'}"
        )
    nan_ok = tuple(nan or ()) == (2, 2)
    bad += not nan_ok
    print(
        f"{label:28} {'nan_filter':18} above_100,nans={tuple(nan or ())}"
        f" {'ok' if nan_ok else 'WRONG, want (2, 2)'}"
    )
    return 1 if bad else 0


def main() -> int:
    cmd, *args = sys.argv[1:]
    if cmd == "setup":
        setup()
    elif cmd == "batch":
        batch(int(args[0]))
    elif cmd == "repartition":
        repartition(args[0])
    elif cmd == "pyiceberg-delete":
        pyiceberg_delete()
    elif cmd == "row-groups":
        return row_groups(args)
    elif cmd == "heads":
        heads()
    elif cmd == "compacted":
        return compacted("--deleted-1" in args, [a for a in args if a != "--deleted-1"])
    elif cmd == "read":
        return read(args[0], "--deleted-1" in args)
    else:
        raise SystemExit(f"unknown command {cmd}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
