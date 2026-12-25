"""Tests for scheduler_state: worker-owned last_run_at persistence."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from dlt_worker.scheduler_state import SchedulerState

_T1 = datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)
_T2 = datetime(2026, 7, 2, 12, 0, 0, tzinfo=UTC)


def test_record_and_load_roundtrip(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.record("p1", _T1)

    reloaded = SchedulerState.load(str(tmp_path))
    got = reloaded.get("p1")
    assert got == _T1
    assert got is not None and got.tzinfo is not None


def test_missing_file_starts_empty(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    assert state.get("p1") is None
    assert "p1" not in state


def test_seed_is_set_if_absent(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.seed("p1", _T1)
    state.seed("p1", _T2)  # must not overwrite

    assert state.get("p1") == _T1
    assert SchedulerState.load(str(tmp_path)).get("p1") == _T1


def test_record_overwrites(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.record("p1", _T1)
    state.record("p1", _T2)

    assert SchedulerState.load(str(tmp_path)).get("p1") == _T2


def test_prune_removes_only_stale(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.record("p1", _T1)
    state.record("p2", _T2)

    state.prune({"p1"})

    reloaded = SchedulerState.load(str(tmp_path))
    assert reloaded.get("p1") == _T1
    assert reloaded.get("p2") is None


def test_corrupt_file_starts_empty_without_raising(tmp_path: Path) -> None:
    (tmp_path / "scheduler.json").write_text("{not json")

    state = SchedulerState.load(str(tmp_path))
    assert state.get("p1") is None

    # And it can save over the corrupt file.
    state.record("p1", _T1)
    assert SchedulerState.load(str(tmp_path)).get("p1") == _T1


def test_zulu_timestamps_accepted(tmp_path: Path) -> None:
    (tmp_path / "scheduler.json").write_text(json.dumps({"p1": "2026-07-01T12:00:00Z"}))

    assert SchedulerState.load(str(tmp_path)).get("p1") == _T1


def test_temp_file_is_gitignored_name(tmp_path: Path) -> None:
    # The state repo's .gitignore covers `..*` — the atomic-write temp file
    # must match it so a mid-write autosave commit can never pick it up.
    from dlt_worker import scheduler_state

    assert scheduler_state._TMP_FILENAME.startswith("..")


def test_no_temp_file_left_behind(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.record("p1", _T1)

    assert [p.name for p in tmp_path.iterdir()] == ["scheduler.json"]


def test_rekey_moves_id_entries_to_names(tmp_path: Path) -> None:
    """Entries a worker wrote under pipeline ids move to the names, on disk."""
    (tmp_path / "scheduler.json").write_text(
        json.dumps({"00000000-0000-4000-8000-000000000001": _T1.isoformat()})
    )
    state = SchedulerState.load(str(tmp_path))

    state.rekey({"00000000-0000-4000-8000-000000000001": "orders"})
    state.prune({"orders"})

    reloaded = SchedulerState.load(str(tmp_path))
    assert reloaded.get("orders") == _T1
    assert "00000000-0000-4000-8000-000000000001" not in reloaded


def test_rekey_keeps_the_later_stamp_when_both_exist(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.record("00000000-0000-4000-8000-000000000001", _T1)
    state.record("orders", _T2)

    state.rekey({"00000000-0000-4000-8000-000000000001": "orders"})

    assert state.get("orders") == _T2
    assert "00000000-0000-4000-8000-000000000001" not in state


def test_rekey_without_id_entries_writes_nothing(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.rekey({"00000000-0000-4000-8000-000000000001": "orders"})
    assert not (tmp_path / "scheduler.json").exists()
