"""Final run reports the worker has not delivered yet, kept on disk.

A run's outcome is known to the worker alone until two writes land: the end
write into the workspace database (local-first, ``workspace_db``) and the
report to workspace-api (``Report{Pipeline,Transformation,Workflow}Run``).
When neither can get through — the node stalled, the database and the API
unreachable — the outcome used to be dropped, and the run stayed ``running``
until a sweep guessed "never reported". Now every final report is written
here, keyed by its run id, *before* either write is tried, and removed once
both have landed or been refused for good. The worker sends what is left at
startup and at the start of every tick (``main._flush_outbox``). Both writes
are upserts on the run id, so sending one again is safe, also after a sweep
has failed the row in the meantime; the API then raises the notification of
the real outcome.

Where: ``<DLT_STATE_DIR>/..run-reports/``, one JSON file per run. The state
dir is the worker's PVC, so a pod restart keeps it; the name starts with
``..`` because the state repo's seeded ``.gitignore`` ignores ``..*`` at any
depth, so the snapshot sidecar never commits a report to Gitea (scheduler.json
uses the same pattern for its temp file). A lost PVC loses the reports, and
the sweeps then cover those runs as before.

Every kept report also leaves an empty ``..run-reports-ran/<kind>-<run id>``
marker that outlives it (``RAN_MAX_AGE_SECONDS``): the worker's record that the id ran
here, for an id the API serves again after its report is gone.

Bounded: at most ``MAX_ENTRIES`` reports, ``MAX_BYTES`` in all, none older
than ``MAX_AGE_SECONDS`` — the oldest go first, and each drop is logged and
counted. Written atomically (temp file, fsync, rename), mode 0600. A report
holds what the API is sent anyway: ids, status, times, counts, the scrubbed
error message, dbt's per-node results and the run's warnings — never a
credential. If the directory cannot be written, the outbox keeps working in
memory: a restart then loses what it held, which is the behavior before it
existed.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from dataclasses import asdict, dataclass, fields
from typing import Any

from dlt_worker import telemetry
from dlt_worker.api_client import (
    PipelineRunReport,
    RunWarning,
    TransformationRunReport,
    WorkflowRunReport,
    WorkflowStepRunReport,
)

logger = logging.getLogger(__name__)

DIRNAME = "..run-reports"

PIPELINE = "pipeline"
TRANSFORMATION = "transformation"
WORKFLOW = "workflow"

# A week covers a long weekend's outage with margin; a report older than
# that has been failed by every sweep, and its run's notification is stale.
MAX_AGE_SECONDS = 7 * 24 * 3600
# A box runs a few dozen runs a day; 500 is weeks of a total outage.
MAX_ENTRIES = 500
# dbt's per-node results are the only large part (a few KB per model).
MAX_BYTES = 64 * 1024 * 1024
# A run whose final report was kept leaves an empty marker,
# ``<dir>-ran/<kind>-<run id>``, that outlives the report: once the report is gone
# (delivered, refused for good, or dropped by the bounds above), the marker
# still says the id ran here, so a served id is never run twice
# (main._finished_here). Twice the report's age, so a report dropped as too
# old still leaves a week of marker; bounded in count as well.
RAN_MAX_AGE_SECONDS = 2 * MAX_AGE_SECONDS
RAN_MAX_ENTRIES = 10 * MAX_ENTRIES
_RAN_SUFFIX = "-ran"

_FORMAT = 1
# Run ids are UUIDs (the API's pending id, or the worker's uuid4); anything
# else never becomes a file name.
_SAFE_ID = re.compile(r"^[A-Za-z0-9-]{1,64}$")
_TMP_SUFFIX = ".tmp"

Report = PipelineRunReport | TransformationRunReport | WorkflowRunReport


@dataclass
class Entry:
    """One final report and what it still owes."""

    kind: str  # PIPELINE | TRANSFORMATION | WORKFLOW
    report: Report
    # Still owes the workspace database's end write (never for a workflow,
    # which only the API records).
    local: bool
    # Still owes the report to workspace-api.
    central: bool
    saved_at: float = 0.0
    # Failed central attempts so far: a workflow is held back from running
    # again for a bounded number of them (main._run_due_workflows).
    attempts: int = 0
    # When a flush last tried it (0: never): the flush goes least recently
    # tried first, so one report that keeps failing cannot hold back the
    # ones behind it.
    tried_at: float = 0.0
    size: int = 0

    @property
    def run_id(self) -> str:
        return self.report.run_id

    @property
    def key(self) -> str:
        return f"{self.kind}-{self.run_id}"

    @property
    def done(self) -> bool:
        return not self.local and not self.central


class ReportOutbox:
    """The worker's undelivered final reports, by kind and run id.

    ``directory`` None keeps them in memory only (the default until
    ``main.run`` opens the state dir's, and in tests).
    """

    def __init__(self, directory: str | None = None) -> None:
        self._dir = directory
        self._entries: dict[str, Entry] = {}
        # "<kind>-<run id>" -> when its first final report was kept.
        self._ran: dict[str, float] = {}
        if directory is not None:
            self._load()
            self._load_ran()

    @classmethod
    def in_state_dir(cls, state_dir: str) -> ReportOutbox:
        return cls(os.path.join(state_dir, DIRNAME))

    def __len__(self) -> int:
        return len(self._entries)

    def entries(self) -> list[Entry]:
        """Oldest first: the order they are sent in."""
        return sorted(self._entries.values(), key=lambda e: e.saved_at)

    def due(self) -> list[Entry]:
        """The order a flush sends them in: least recently tried first, a
        workflow's after the step runs it names (their row should read as
        the workflow report says), then oldest."""
        return sorted(
            self._entries.values(),
            key=lambda e: (e.tried_at, e.kind == WORKFLOW, e.saved_at),
        )

    def run_ids(self) -> set[str]:
        return {e.run_id for e in self._entries.values()}

    def get(self, kind: str, run_id: str) -> Entry | None:
        """The undelivered final report of this run, if the outbox holds it."""
        return self._entries.get(f"{kind}-{run_id}")

    def workflow_entry(self, workflow_id: str) -> Entry | None:
        """The newest undelivered final report of a run of this workflow."""
        for entry in reversed(self.entries()):
            report = entry.report
            if (
                entry.kind == WORKFLOW
                and isinstance(report, WorkflowRunReport)
                and report.workflow_id == workflow_id
            ):
                return entry
        return None

    def put(self, entry: Entry) -> None:
        """Keep a final report, before either write is tried."""
        entry.saved_at = entry.saved_at or time.time()
        self._entries[entry.key] = entry
        self._write(entry)
        self._mark_ran(entry)
        self.prune()

    def ran(self, kind: str, run_id: str) -> bool:
        """Whether a final report of this run was ever kept here (within
        RAN_MAX_AGE_SECONDS), delivered since or not."""
        return f"{kind}-{run_id}" in self._ran

    def mark_ran(self, kind: str, run_id: str) -> None:
        """Record, durably, that a run of this id has started here — for a
        run with no other record until its end (a workflow run: main's
        _execute_workflow), so a worker killed mid-run never runs the served
        id again."""
        self._mark(f"{kind}-{run_id}", run_id, durable=True)

    def _mark_ran(self, entry: Entry) -> None:
        self._mark(entry.key, entry.run_id, durable=False)

    def _mark(self, key: str, run_id: str, *, durable: bool) -> None:
        if key in self._ran:
            return
        self._ran[key] = time.time()
        if self._dir is None or not _SAFE_ID.match(run_id):
            return
        ran_dir = self._dir + _RAN_SUFFIX
        try:
            os.makedirs(ran_dir, mode=0o700, exist_ok=True)
            fd = os.open(os.path.join(ran_dir, key), os.O_WRONLY | os.O_CREAT, 0o600)
            try:
                if durable:
                    os.fsync(fd)
            finally:
                os.close(fd)
            if durable:
                dir_fd = os.open(ran_dir, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
        except OSError:
            logger.warning(
                "Could not mark run %s as run on disk — a restart forgets it",
                run_id,
                exc_info=True,
            )

    def save(self, entry: Entry) -> None:
        """Persist what an entry still owes, or remove it once it owes
        nothing."""
        if entry.done:
            self.remove(entry)
            return
        if entry.key in self._entries:
            self._write(entry)

    def remove(self, entry: Entry) -> None:
        self._entries.pop(entry.key, None)
        if self._dir is None:
            return
        try:
            os.unlink(self._path(entry))
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning(
                "Could not remove the delivered report of run %s",
                entry.run_id,
                exc_info=True,
            )

    def prune(self, now: float | None = None) -> None:
        """Drop what is too old, then the oldest past the count and size
        bounds."""
        now = time.time() if now is None else now
        kept = self.entries()
        for entry in [e for e in kept if now - e.saved_at > MAX_AGE_SECONDS]:
            self._drop(entry, "too old")
            kept.remove(entry)
        total = sum(e.size for e in kept)
        while kept and (len(kept) > MAX_ENTRIES or total > MAX_BYTES):
            entry = kept.pop(0)
            total -= entry.size
            self._drop(entry, "outbox full")
        marks = sorted(self._ran.items(), key=lambda kv: kv[1])
        old = [k for k, at in marks if now - at > RAN_MAX_AGE_SECONDS]
        old += [k for k, _ in marks[: max(0, len(marks) - RAN_MAX_ENTRIES)]]
        for key in dict.fromkeys(old):
            self._ran.pop(key, None)
            if self._dir is not None:
                _unlink_quietly(os.path.join(self._dir + _RAN_SUFFIX, key))

    def _drop(self, entry: Entry, reason: str) -> None:
        self.remove(entry)
        telemetry.add_event(
            "run_report.dropped",
            {telemetry.ATTR_RUN_ID: entry.run_id, "dlt_worker.reason": reason},
        )
        logger.error(
            "Dropping the undelivered final report of %s run %s (%s, %s): %s",
            entry.kind,
            entry.run_id,
            entry.report.status,
            "owes "
            + " and ".join(
                n
                for n, owed in (("local", entry.local), ("API", entry.central))
                if owed
            ),
            reason,
        )

    # --- disk ---

    def _path(self, entry: Entry) -> str:
        assert self._dir is not None
        return os.path.join(self._dir, entry.key + ".json")

    def _write(self, entry: Entry) -> None:
        payload = json.dumps(
            {
                "format": _FORMAT,
                "kind": entry.kind,
                "local": entry.local,
                "central": entry.central,
                "saved_at": entry.saved_at,
                "attempts": entry.attempts,
                "tried_at": entry.tried_at,
                "report": asdict(entry.report),
            },
            sort_keys=True,
        ).encode()
        entry.size = len(payload)
        if self._dir is None:
            return
        if not _SAFE_ID.match(entry.run_id):
            logger.warning(
                "Run id %r is not file-safe — its undelivered report is kept "
                "in memory only",
                entry.run_id,
            )
            return
        path = self._path(entry)
        tmp = path + _TMP_SUFFIX
        try:
            os.makedirs(self._dir, mode=0o700, exist_ok=True)
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, path)
            dir_fd = os.open(self._dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            logger.exception(
                "Could not keep the final report of run %s on disk — it is "
                "kept in memory only, and a restart loses it",
                entry.run_id,
            )

    def _load(self) -> None:
        assert self._dir is not None
        try:
            names = sorted(os.listdir(self._dir))
        except FileNotFoundError:
            return
        except OSError:
            logger.exception("Could not read the report outbox %s", self._dir)
            return
        for name in names:
            path = os.path.join(self._dir, name)
            if name.endswith(_TMP_SUFFIX):
                # A write the last worker did not finish: the rename never
                # happened, so the previous version (if any) is the record.
                _unlink_quietly(path)
                continue
            if not name.endswith(".json"):
                continue
            try:
                with open(path, "rb") as f:
                    raw = f.read()
                entry = _decode(json.loads(raw))
            except Exception:
                logger.exception(
                    "Unreadable report %s in the outbox — removing it", name
                )
                _unlink_quietly(path)
                continue
            entry.size = len(raw)
            self._entries[entry.key] = entry
            self._ran.setdefault(entry.key, entry.saved_at)
        if self._entries:
            logger.warning(
                "%d final run report(s) from before the restart not delivered "
                "yet — sending them again",
                len(self._entries),
            )
        self.prune()

    def _load_ran(self) -> None:
        assert self._dir is not None
        ran_dir = self._dir + _RAN_SUFFIX
        try:
            names = os.listdir(ran_dir)
        except OSError:
            names = []
        for name in names:
            try:
                self._ran.setdefault(
                    name, os.stat(os.path.join(ran_dir, name)).st_mtime
                )
            except OSError:
                pass
        self.prune()


def _unlink_quietly(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def _known(cls: Any, data: dict[str, Any]) -> dict[str, Any]:
    """The fields ``cls`` has: a file a newer worker wrote may carry more."""
    names = {f.name for f in fields(cls)}
    return {k: v for k, v in data.items() if k in names}


def _decode(data: dict[str, Any]) -> Entry:
    if data.get("format") != _FORMAT:
        raise ValueError(f"unknown outbox format {data.get('format')!r}")
    kind = data["kind"]
    raw = data["report"]
    report: Report
    if kind == PIPELINE:
        fields_ = _known(PipelineRunReport, raw)
        fields_["warnings"] = [
            RunWarning(**_known(RunWarning, w)) for w in fields_.get("warnings", [])
        ]
        report = PipelineRunReport(**fields_)
    elif kind == TRANSFORMATION:
        report = TransformationRunReport(**_known(TransformationRunReport, raw))
    elif kind == WORKFLOW:
        fields_ = _known(WorkflowRunReport, raw)
        fields_["step_runs"] = [
            WorkflowStepRunReport(**_known(WorkflowStepRunReport, s))
            for s in fields_.get("step_runs", [])
        ]
        report = WorkflowRunReport(**fields_)
    else:
        raise ValueError(f"unknown report kind {kind!r}")
    if not report.run_id:
        raise ValueError("report without a run id")
    return Entry(
        kind=kind,
        report=report,
        local=bool(data["local"]),
        central=bool(data["central"]),
        saved_at=float(data["saved_at"]),
        attempts=int(data.get("attempts", 0)),
        tried_at=float(data.get("tried_at", 0.0)),
    )
