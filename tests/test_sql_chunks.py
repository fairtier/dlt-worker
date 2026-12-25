"""sql_database chunks sized by bytes (sql_chunks), against a real SQLite table."""

from __future__ import annotations

import gc
import logging
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from dlt.sources.sql_database import sql_database

from dlt_worker import memory, sql_chunks
from dlt_worker.sql_chunks import ByteBudgetTableLoader

MIB = 1024 * 1024
ROWS = 3000


def _table(tmp_path: Path, body: int) -> str:
    """ROWS rows with a text of ``body`` bytes each."""
    path = tmp_path / f"src-{body}.db"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, body TEXT)")
    con.executemany(
        "INSERT INTO t VALUES (?, ?, ?)",
        [(i, f"row {i}", "x" * body) for i in range(ROWS)],
    )
    con.commit()
    con.close()
    return f"sqlite:///{path}"


@pytest.fixture
def db(tmp_path: Path) -> str:
    """Short rows."""
    return _table(tmp_path, 10)


@pytest.fixture
def wide(tmp_path: Path) -> str:
    """Rows of ~20 KB."""
    return _table(tmp_path, 20_000)


@pytest.fixture
def chunks(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The row count of every chunk the loader converts."""
    seen: list[int] = []
    convert = ByteBudgetTableLoader._convert

    def recording(self: Any, rows: list[Any], *args: Any) -> Any:
        seen.append(len(rows))
        return convert(self, rows, *args)

    monkeypatch.setattr(ByteBudgetTableLoader, "_convert", recording)
    return seen


def _read(
    url: str, backend: Any, loader: Any = ByteBudgetTableLoader, **kw: Any
) -> list[int]:
    source = sql_database(
        credentials=url,
        table_names=["t"],
        backend=backend,
        table_loader_class=loader,
        **kw,
    )
    ids: list[int] = []
    for item in source.resources["t"]:
        if backend == "pyarrow":
            ids.extend(item.column("id").to_pylist())
        else:
            ids.append(item["id"])
    return ids


def _cgroup(tmp_path: Path, limit: str, anon: int) -> Path:
    root = tmp_path / "cgroup"
    root.mkdir()
    (root / "memory.max").write_text(limit + "\n")
    (root / "memory.stat").write_text(f"file 123\nanon {anon}\nshmem 0\n")
    return root


def test_budget_is_what_the_cgroup_has_left(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(memory, "CGROUP", _cgroup(tmp_path, str(640 * MIB), 200 * MIB))
    assert (
        sql_chunks.chunk_budget() == 640 * MIB - 200 * MIB - sql_chunks.EXTRACT_RESERVE
    )


def test_budget_has_a_floor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(memory, "CGROUP", _cgroup(tmp_path, str(640 * MIB), 600 * MIB))
    assert sql_chunks.chunk_budget() == sql_chunks.MIN_BUDGET


def test_budget_without_a_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(memory, "CGROUP", _cgroup(tmp_path, "max", 0))
    assert sql_chunks.chunk_budget() == sql_chunks.NO_CGROUP_BUDGET_MIB * MIB
    monkeypatch.setenv(sql_chunks.NO_CGROUP_BUDGET_ENV, "64")
    assert sql_chunks.chunk_budget() == 64 * MIB
    monkeypatch.setattr(memory, "CGROUP", tmp_path / "missing")
    assert sql_chunks.chunk_budget() == 64 * MIB


def test_rows_for_stays_within_bounds() -> None:
    factor = sql_chunks.HOLD_FACTOR["pyarrow"]
    assert sql_chunks.rows_for(int(1000 * MIB), 1000, 50_000, "pyarrow") == 50_000
    assert (
        sql_chunks.rows_for(int(2000 * 1000 * factor), 1000, 50_000, "pyarrow") == 2000
    )
    # The budget alone decides how few, down to one row.
    assert sql_chunks.rows_for(1, 1000, 50_000, "pyarrow") == 1
    # sqlalchemy rows hold more: a dict a row.
    assert sql_chunks.rows_for(int(10 * MIB), 1000, 50_000, "sqlalchemy") < (
        sql_chunks.rows_for(int(10 * MIB), 1000, 50_000, "pyarrow")
    )


def test_row_bytes_is_the_widest_of_the_sample() -> None:
    rows = [(1, "a"), (2, "b" * 100_000)] * 1000
    assert sql_chunks.row_bytes(rows) > 100_000
    assert sql_chunks.row_bytes([]) == 0
    # JSON values are counted one level down.
    assert sql_chunks.row_bytes([({"k": "v" * 5000},)]) > 5000


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
def test_wide_rows_get_small_chunks_and_every_row_arrives(
    wide: str, backend: str, chunks: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    # 4 MiB over rows of ~20 KB held ~3-4.5 times: 40-70 rows a chunk.
    monkeypatch.setattr(sql_chunks, "chunk_budget", lambda: 4 * MIB)
    monkeypatch.setattr(sql_chunks, "FIRST_CHUNK_ROWS", 200)
    monkeypatch.setattr(sql_chunks, "MIN_CHUNK_ROWS", 10)

    ids = _read(wide, backend)

    assert sorted(ids) == list(range(ROWS))
    assert chunks[0] == 200
    assert 10 < max(chunks[1:]) < 100
    assert not ByteBudgetTableLoader._live


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
def test_short_rows_grow_to_the_cap(
    db: str, backend: str, chunks: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sql_chunks, "chunk_budget", lambda: 4 * MIB)
    monkeypatch.setattr(sql_chunks, "FIRST_CHUNK_ROWS", 200)

    ids = _read(db, backend, chunk_size=1000)

    assert sorted(ids) == list(range(ROWS))
    assert chunks == [200, 1000, 1000, 800]


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
def test_without_pressure_the_cap_is_kept(
    db: str, backend: str, chunks: list[int]
) -> None:
    ids = _read(db, backend, chunk_size=500)

    assert sorted(ids) == list(range(ROWS))
    assert chunks == [sql_chunks.FIRST_CHUNK_ROWS] + [500] * 5 + [400]


def test_an_explicit_chunk_size_clamped_warns(
    db: str,
    chunks: list[int],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(sql_chunks, "chunk_budget", lambda: 1 * MIB)
    monkeypatch.setattr(sql_chunks, "MIN_CHUNK_ROWS", 10)
    explicit = ByteBudgetTableLoader.loader_class(explicit_chunk_size=True)

    with caplog.at_level(logging.INFO, logger="dlt_worker.sql_chunks"):
        _read(db, "pyarrow", loader=explicit, chunk_size=2000)

    clamps = [r for r in caplog.records if "chunks of" in r.getMessage()]
    assert len(clamps) == 1  # once, not per chunk
    assert clamps[0].levelno == logging.WARNING
    assert "source_config.chunk_size" in clamps[0].getMessage()
    assert max(chunks[1:]) < 2000


def test_dlts_default_clamped_is_only_info(
    db: str,
    chunks: list[int],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(sql_chunks, "chunk_budget", lambda: 1 * MIB)

    with caplog.at_level(logging.INFO, logger="dlt_worker.sql_chunks"):
        _read(db, "pyarrow")

    clamps = [r for r in caplog.records if "chunks of" in r.getMessage()]
    assert [r.levelno for r in clamps] == [logging.INFO]


def test_tables_read_side_by_side_share_the_budget(
    wide: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    budgets: list[int] = []
    rows_for = sql_chunks.rows_for

    def recording(budget: int, *args: Any) -> int:
        budgets.append(budget)
        return rows_for(budget, *args)

    monkeypatch.setattr(sql_chunks, "chunk_budget", lambda: 8 * MIB)
    monkeypatch.setattr(sql_chunks, "FIRST_CHUNK_ROWS", 100)
    monkeypatch.setattr(sql_chunks, "rows_for", recording)

    def resource() -> Any:
        source = sql_database(
            credentials=wide,
            table_names=["t"],
            backend="pyarrow",
            table_loader_class=ByteBudgetTableLoader,
        )
        return iter(source.resources["t"])

    one = resource()
    two = resource()
    next(one)
    next(one)  # one table alone: the whole budget
    next(two)
    next(one)  # two at once: half each

    assert budgets[0] == 8 * MIB
    assert budgets[-1] == 4 * MIB
    del one, two
    gc.collect()
    assert not ByteBudgetTableLoader._live


@pytest.fixture
def no_buffer_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(os.environ):
        if key.endswith("DATA_WRITER__BUFFER_MAX_ITEMS"):
            monkeypatch.delenv(key)


def _buffer_env() -> dict[str, str]:
    return {
        k: v
        for k, v in os.environ.items()
        if k.endswith("DATA_WRITER__BUFFER_MAX_ITEMS")
    }


def test_writer_buffers_are_put_back(
    no_buffer_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NORMALIZE__DATA_WRITER__BUFFER_MAX_ITEMS", "777")
    with sql_chunks.writer_buffers("lines"):
        assert _buffer_env() == {
            "SOURCES__DATA_WRITER__BUFFER_MAX_ITEMS": "1",
            "LINES__SOURCES__DATA_WRITER__BUFFER_MAX_ITEMS": "1",
            "NORMALIZE__DATA_WRITER__BUFFER_MAX_ITEMS": "777",
        }
        sql_chunks._hold_normalize_buffer(40)
    assert _buffer_env() == {"NORMALIZE__DATA_WRITER__BUFFER_MAX_ITEMS": "777"}


def test_a_file_line_is_a_chunk_and_normalize_buffers_no_more(
    db: str,
    tmp_path: Path,
    chunks: list[int],
    monkeypatch: pytest.MonkeyPatch,
    no_buffer_env: None,
) -> None:
    """sqlalchemy's extract file has a line a write; normalize reads a line at
    once, so neither may hold more rows than the chunk the budget allowed."""
    import gzip

    import dlt

    monkeypatch.setattr(sql_chunks, "chunk_budget", lambda: 1 * MIB)
    monkeypatch.setattr(sql_chunks, "FIRST_CHUNK_ROWS", 50)
    pipeline = dlt.pipeline("lines", pipelines_dir=str(tmp_path / "p"))
    source = sql_database(
        credentials=db,
        table_names=["t"],
        backend="sqlalchemy",
        table_loader_class=ByteBudgetTableLoader,
    )
    with sql_chunks.writer_buffers("lines"):
        pipeline.extract(source)
        normalize_buffer = os.environ["LINES__NORMALIZE__DATA_WRITER__BUFFER_MAX_ITEMS"]

    files = list((tmp_path / "p").glob("**/t.*.typed-jsonl*"))
    lines = sum(gzip.decompress(f.read_bytes()).count(b"\n") for f in files)
    assert max(chunks) < 5000
    assert lines == len(chunks)
    assert int(normalize_buffer) == min(chunks[1:-1])  # the last is what was left
    assert _buffer_env() == {}
