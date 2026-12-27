"""Tests for report_outbox: undelivered final run reports kept on disk."""

from __future__ import annotations

import json
import os
import stat
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from dlt_worker import report_outbox
from dlt_worker.api_client import (
    PipelineRunReport,
    RunWarning,
    TransformationRunReport,
    WorkflowRunReport,
    WorkflowStepRunReport,
)
from dlt_worker.report_outbox import Entry, ReportOutbox

RUN = "0b6f9c3e-8d7a-4d0e-9a1c-2f3b4c5d6e7f"


def _pipeline(run_id: str = RUN) -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id="p1",
        status="success",
        started_at="2026-12-25T02:00:00+00:00",
        completed_at="2026-12-25T02:31:00+00:00",
        rows_loaded=42,
        run_id=run_id,
        warnings=[RunWarning(code="c", message="m", params={"resource": "r"})],
        dlt_name="orders",
    )


def _transformation(run_id: str = RUN) -> TransformationRunReport:
    return TransformationRunReport(
        transformation_id="t1",
        status="failed",
        started_at="2026-12-25T02:00:00+00:00",
        completed_at="2026-12-25T02:31:00+00:00",
        models_total=3,
        models_failed=1,
        model_results='[{"name": "m1"}]',
        error_message="model m1 failed",
        run_id=run_id,
    )


def _workflow(run_id: str = RUN) -> WorkflowRunReport:
    return WorkflowRunReport(
        run_id=run_id,
        workflow_id="w1",
        status="failed",
        trigger="schedule",
        started_at="2026-12-25T02:00:00+00:00",
        completed_at="2026-12-25T02:31:00+00:00",
        step_runs=[
            WorkflowStepRunReport(
                position=0, kind="pipeline", ref_id="p1", name="orders", status="failed"
            )
        ],
    )


def _dir(state: Path) -> Path:
    return state / report_outbox.DIRNAME


class TestRestart:
    @pytest.mark.parametrize(
        ("kind", "report"),
        [
            (report_outbox.PIPELINE, _pipeline()),
            (report_outbox.TRANSFORMATION, _transformation()),
            (report_outbox.WORKFLOW, _workflow()),
        ],
    )
    def test_a_new_process_finds_what_the_last_one_kept(
        self, tmp_path: Path, kind: str, report: report_outbox.Report
    ) -> None:
        """The incident case: the worker knew the outcome and could deliver
        neither write. A pod restart (a new process on the same volume)
        must still have the report, as it was, with what it owes."""
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        outbox.put(Entry(kind, report, local=True, central=True, attempts=3))

        reopened = ReportOutbox.in_state_dir(str(tmp_path))

        [entry] = reopened.entries()
        assert entry.kind == kind
        assert entry.report == report
        assert (entry.local, entry.central, entry.attempts) == (True, True, 3)
        assert reopened.run_ids() == {RUN}

    def test_what_was_delivered_is_gone_after_a_restart(self, tmp_path: Path) -> None:
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        entry = Entry(report_outbox.PIPELINE, _pipeline(), local=True, central=True)
        outbox.put(entry)
        entry.local = False
        outbox.save(entry)
        assert json.loads(next(_dir(tmp_path).iterdir()).read_text())["local"] is False

        entry.central = False
        outbox.save(entry)

        assert list(_dir(tmp_path).iterdir()) == []
        assert len(ReportOutbox.in_state_dir(str(tmp_path))) == 0

    def test_a_file_from_a_newer_worker_still_loads(self, tmp_path: Path) -> None:
        """A rollback must not lose what a newer image kept: unknown fields
        are left out, not fatal."""
        ReportOutbox.in_state_dir(str(tmp_path)).put(
            Entry(report_outbox.PIPELINE, _pipeline(), local=False, central=True)
        )
        [path] = _dir(tmp_path).iterdir()
        data = json.loads(path.read_text())
        data["report"]["a_newer_field"] = 1
        data["report"]["warnings"][0]["severity"] = "high"
        path.write_text(json.dumps(data))

        [entry] = ReportOutbox.in_state_dir(str(tmp_path)).entries()
        assert entry.report == _pipeline()

    def test_corrupt_files_and_unfinished_writes_are_cleared(
        self, tmp_path: Path
    ) -> None:
        directory = _dir(tmp_path)
        directory.mkdir()
        (directory / f"pipeline-{RUN}.json").write_text("{not json")
        (directory / f"pipeline-{RUN}.json.tmp").write_text("half")

        assert len(ReportOutbox.in_state_dir(str(tmp_path))) == 0
        assert list(directory.iterdir()) == []

    def test_entries_come_back_oldest_first(self, tmp_path: Path) -> None:
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        base = time.time() - 1000
        for n, saved_at in ((1, 300.0), (2, 100.0), (3, 200.0)):
            outbox.put(
                Entry(
                    report_outbox.PIPELINE,
                    _pipeline(f"run-{n}"),
                    local=False,
                    central=True,
                    saved_at=base + saved_at,
                )
            )
        reopened = ReportOutbox.in_state_dir(str(tmp_path))
        assert [e.run_id for e in reopened.entries()] == ["run-2", "run-3", "run-1"]


class TestDisk:
    def test_written_atomically_private_and_gitignored(self, tmp_path: Path) -> None:
        """tmp + rename (no half file under the real name), 0600, and in a
        directory the state repo's seeded .gitignore (`..*`) already covers,
        so the snapshot sidecar never commits a report."""
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        with patch.object(report_outbox.os, "replace", wraps=os.replace) as replace:
            outbox.put(
                Entry(report_outbox.PIPELINE, _pipeline(), local=True, central=True)
            )
        [(src, dst), _] = replace.call_args
        assert src == dst + ".tmp"
        assert report_outbox.DIRNAME.startswith("..")
        [path] = _dir(tmp_path).iterdir()
        assert path.name == f"pipeline-{RUN}.json"
        assert stat.S_IMODE(path.stat().st_mode) == 0o600

    def test_an_unwritable_volume_keeps_the_report_in_memory(
        self, tmp_path: Path
    ) -> None:
        blocker = tmp_path / "state"
        blocker.write_text("a file where the state dir should be")
        outbox = ReportOutbox.in_state_dir(str(blocker))

        outbox.put(Entry(report_outbox.PIPELINE, _pipeline(), local=True, central=True))

        assert outbox.run_ids() == {RUN}

    def test_an_unsafe_run_id_never_becomes_a_path(self, tmp_path: Path) -> None:
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        outbox.put(
            Entry(
                report_outbox.PIPELINE,
                _pipeline("../../etc/x"),
                local=False,
                central=True,
            )
        )
        assert outbox.run_ids() == {"../../etc/x"}
        assert not _dir(tmp_path).exists() or list(_dir(tmp_path).iterdir()) == []

    def test_no_credentials_in_a_report(self, tmp_path: Path) -> None:
        """A report holds what the API is sent: none of the report types has
        a field for a credential, so none can reach the volume."""
        names: set[str] = set()
        for cls in (
            PipelineRunReport,
            TransformationRunReport,
            WorkflowRunReport,
            WorkflowStepRunReport,
            RunWarning,
        ):
            names |= set(cls.__dataclass_fields__)
        for word in ("secret", "password", "token", "credential", "key"):
            assert not any(word in n for n in names), word


class TestBounds:
    def test_too_old_reports_are_dropped(self, tmp_path: Path) -> None:
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        outbox.put(
            Entry(
                report_outbox.PIPELINE,
                _pipeline(),
                local=False,
                central=True,
            )
        )
        assert len(outbox) == 1
        outbox.prune(now=time.time() + report_outbox.MAX_AGE_SECONDS + 1)
        assert len(outbox) == 0
        assert list(_dir(tmp_path).iterdir()) == []

    def test_the_oldest_go_past_the_count(self, tmp_path: Path) -> None:
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        with patch.object(report_outbox, "MAX_ENTRIES", 2):
            for n in range(3):
                outbox.put(
                    Entry(
                        report_outbox.PIPELINE,
                        _pipeline(f"run-{n}"),
                        local=False,
                        central=True,
                        saved_at=time.time() - 100 + n,
                    )
                )
        assert outbox.run_ids() == {"run-1", "run-2"}
        assert len(list(_dir(tmp_path).iterdir())) == 2

    def test_the_oldest_go_past_the_size(self, tmp_path: Path) -> None:
        outbox = ReportOutbox.in_state_dir(str(tmp_path))
        big = _transformation("run-big")
        big.model_results = json.dumps([{"name": "m" * 1000}])
        with patch.object(report_outbox, "MAX_BYTES", 1500):
            outbox.put(
                Entry(
                    report_outbox.TRANSFORMATION,
                    big,
                    local=False,
                    central=True,
                    saved_at=time.time() - 100,
                )
            )
            outbox.put(
                Entry(
                    report_outbox.PIPELINE,
                    _pipeline("run-small"),
                    local=False,
                    central=True,
                    saved_at=time.time() - 99,
                )
            )
        assert outbox.run_ids() == {"run-small"}


def test_workflow_entry_finds_a_workflows_kept_report() -> None:
    outbox = ReportOutbox()
    outbox.put(Entry(report_outbox.PIPELINE, _pipeline("p"), local=False, central=True))
    outbox.put(Entry(report_outbox.WORKFLOW, _workflow("w"), local=False, central=True))
    entry = outbox.workflow_entry("w1")
    assert entry is not None
    assert entry.run_id == "w"
    assert outbox.workflow_entry("w2") is None


class TestRanMarkers:
    """A kept report leaves a marker that outlives it: the worker's record
    that the id ran here (main._finished_here)."""

    def _entry(self, run_id: str = "r-1") -> report_outbox.Entry:
        report = WorkflowRunReport(
            run_id=run_id,
            workflow_id="w1",
            status="success",
            trigger="manual",
            started_at="",
        )
        return report_outbox.Entry(
            report_outbox.WORKFLOW, report, local=False, central=True
        )

    def test_marker_outlives_the_report_and_a_restart(self, tmp_path: Path) -> None:
        box = report_outbox.ReportOutbox(str(tmp_path))
        entry = self._entry()
        box.put(entry)
        box.remove(entry)

        again = report_outbox.ReportOutbox(str(tmp_path))
        assert len(again) == 0
        assert again.ran(report_outbox.WORKFLOW, "r-1")
        assert not again.ran(report_outbox.PIPELINE, "r-1")

    def test_marker_is_pruned_after_its_age(self, tmp_path: Path) -> None:
        box = report_outbox.ReportOutbox(str(tmp_path))
        entry = self._entry()
        box.put(entry)
        box.remove(entry)

        box.prune(now=time.time() + report_outbox.RAN_MAX_AGE_SECONDS + 1)

        assert not box.ran(report_outbox.WORKFLOW, "r-1")
        assert os.listdir(str(tmp_path) + "-ran") == []
