"""Tests for scheduler_state: worker-owned last_run_at persistence."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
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


_ID = "00000000-0000-4000-8000-000000000001"
_NEW_ID = "00000000-0000-4000-8000-000000000002"


def test_sync_ids_finds_an_older_workers_entry_under_the_name(tmp_path: Path) -> None:
    """State an id-keyed worker wrote is found under the name, and the id
    entry stays for a worker rolled back to that version."""
    (tmp_path / "scheduler.json").write_text(json.dumps({_ID: _T1.isoformat()}))
    state = SchedulerState.load(str(tmp_path))

    state.sync_ids({_ID: "orders"})
    state.prune({"orders", _ID})

    reloaded = SchedulerState.load(str(tmp_path))
    assert reloaded.get("orders") == _T1
    assert reloaded.get(_ID) == _T1


def test_record_writes_the_name_and_the_id(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.record("orders", _T1, _ID)
    raw = json.loads((tmp_path / "scheduler.json").read_text())
    assert raw == {"orders": _T1.isoformat(), _ID: _T1.isoformat()}


def test_a_moved_file_keeps_its_last_run(tmp_path: Path) -> None:
    """Same id, new stem (a rename on an older API, a converge move)."""
    state = SchedulerState.load(str(tmp_path))
    state.record("orders-old", _T1, _ID)

    state.sync_ids({_ID: "orders"})
    state.prune({"orders", _ID})

    assert state.get("orders") == _T1
    assert "orders-old" not in state


def test_a_recreated_pipeline_under_the_name_starts_fresh(tmp_path: Path) -> None:
    """orders deleted, orders created again: a new id, no last run."""
    state = SchedulerState.load(str(tmp_path))
    state.record("orders", _T1, _ID)

    state.sync_ids({_NEW_ID: "orders"})
    state.prune({"orders", _NEW_ID})

    assert state.get("orders") is None
    assert _ID not in state


def test_sync_ids_with_nothing_to_change_writes_nothing(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.sync_ids({_ID: "orders"})
    assert not (tmp_path / "scheduler.json").exists()


def test_adopt_names_moves_an_older_workers_name_entry_to_the_key(
    tmp_path: Path,
) -> None:
    """A worker before dlt_name keys wrote the name. The entry moves to the
    key and the name's goes, so a pipeline created under the name later can
    never be taken for the one that ran."""
    (tmp_path / "scheduler.json").write_text(json.dumps({"orders": _T1.isoformat()}))
    state = SchedulerState.load(str(tmp_path))

    state.adopt_names({"orders": "dlt/pipeline_a", "plain": "plain"})

    reloaded = SchedulerState.load(str(tmp_path))
    assert reloaded.get("dlt/pipeline_a") == _T1
    assert "orders" not in reloaded


def test_adopt_names_keeps_the_later_stamp(tmp_path: Path) -> None:
    later = _T1 + timedelta(hours=1)
    (tmp_path / "scheduler.json").write_text(
        json.dumps({"orders": later.isoformat(), "dlt/pipeline_a": _T1.isoformat()})
    )
    state = SchedulerState.load(str(tmp_path))

    state.adopt_names({"orders": "dlt/pipeline_a"})

    assert state.get("dlt/pipeline_a") == later
    assert "orders" not in state


def test_adopt_names_runs_once(tmp_path: Path) -> None:
    """After the first adoption a name entry is this worker's own, for a
    file without a dlt_name line (orders, run, then deleted). A pipeline
    created again under the name with a dlt_name of its own does not get
    that last run."""
    state = SchedulerState.load(str(tmp_path))
    state.adopt_names({})
    state.record("orders", _T1)

    reloaded = SchedulerState.load(str(tmp_path))
    reloaded.adopt_names({"orders": "dlt/pipeline_new"})

    assert reloaded.get("dlt/pipeline_new") is None


def test_the_adoption_mark_survives_a_prune(tmp_path: Path) -> None:
    state = SchedulerState.load(str(tmp_path))
    state.adopt_names({})
    state.record("orders", _T1)
    state.prune(set())

    reloaded = SchedulerState.load(str(tmp_path))
    reloaded.record("orders", _T2)
    reloaded.adopt_names({"orders": "dlt/pipeline_a"})
    assert reloaded.get("dlt/pipeline_a") is None


def test_a_late_finish_does_not_stamp_a_pipeline_recreated_under_the_name(
    tmp_path: Path,
) -> None:
    """orders (dlt_name a) finishes after it was deleted and a new orders
    (dlt_name b) was created: the stamp is a's, and goes with the prune."""
    state = SchedulerState.load(str(tmp_path))
    state.record("dlt/pipeline_a", _T1)

    state.adopt_names({"orders": "dlt/pipeline_b"})
    state.prune({"dlt/pipeline_b"})

    assert state.get("dlt/pipeline_b") is None
    assert "dlt/pipeline_a" not in state


def test_a_tick_with_unreadable_files_does_not_finish_the_adoption(
    tmp_path: Path,
) -> None:
    """A file that failed to parse keeps its old name entry; once it reads,
    the entry is moved."""
    state = SchedulerState.load(str(tmp_path))
    state.record("orders", _T1)
    state.adopt_names({}, complete=False)

    reloaded = SchedulerState.load(str(tmp_path))
    reloaded.adopt_names({"orders": "dlt/orders"})
    assert reloaded.get("dlt/orders") == _T1
