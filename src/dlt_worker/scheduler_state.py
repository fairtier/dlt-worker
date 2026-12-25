"""Worker-owned scheduling state for files mode.

In files mode the worker — not the central API — owns ``last_run_at``.
It lives in ``<state_dir>/scheduler.json`` as a flat
``{key: ISO-8601 UTC}`` object, deliberately inside the git-synced dlt state
directory so it snapshots, restores, and (when needed) gets
break-glass-edited together with the rest of the machine state.

The key is the pipeline's data identity, ``dlt/<dlt_name>`` (``main._state_key``),
and the file stem only for a file without a ``dlt_name`` line. A name passes
to another pipeline when one is deleted and another created under it, also
while the old one's run is still going; its ``dlt_name`` never does
(workspace-api keeps it reserved while the archived row exists), so a late
finish of the old run stamps the old pipeline's entry, which the next prune
drops, and never the new one's. While a file carries ``id:`` the entry is
kept under the id too (``sync_ids``), for a worker image rolled back to one
that keys by id.

Persistence is best-effort: a corrupt or unwritable file degrades to
in-memory state and a log line, never a crashed scheduler.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime

logger = logging.getLogger(__name__)

_FILENAME = "scheduler.json"
# Set once the name entries of a worker before dlt_name keys were moved
# (adopt_names). Not a stem nor an id (a "/"), and a timestamp like every
# value, so an older worker reads the file and prunes the key; the next
# upgrade then moves what that worker wrote under names again.
_ADOPTED_KEY = "/names-adopted"
# The state repo's .gitignore covers `..*` — this name keeps a mid-write
# temp file out of autosave commits.
_TMP_FILENAME = ".." + _FILENAME + ".tmp"


class SchedulerState:
    def __init__(self, state_dir: str, entries: dict[str, datetime]) -> None:
        self._state_dir = state_dir
        self._entries = entries

    @classmethod
    def load(cls, state_dir: str) -> SchedulerState:
        """Read scheduler.json; a missing or corrupt file starts empty.

        Callers load fresh every tick rather than caching, so an operator
        edit of scheduler.json pulled in by the state sidecar takes effect
        on the next evaluation.
        """
        path = os.path.join(state_dir, _FILENAME)
        entries: dict[str, datetime] = {}
        try:
            with open(path, encoding="utf-8") as f:
                raw = json.load(f)
            for pipeline_id, stamp in raw.items():
                entries[pipeline_id] = datetime.fromisoformat(str(stamp))
        except FileNotFoundError:
            pass
        except (OSError, ValueError, AttributeError):
            # Corrupt state re-seeds from the API's last_run_at on the same
            # tick when central is reachable — losing it is recoverable.
            logger.warning(
                "Corrupt %s — starting with empty scheduler state", path, exc_info=True
            )
        return cls(state_dir, entries)

    def get(self, pipeline_id: str) -> datetime | None:
        return self._entries.get(pipeline_id)

    def __contains__(self, pipeline_id: str) -> bool:
        return pipeline_id in self._entries

    def seed(self, key: str, at: datetime, pipeline_id: str = "") -> None:
        """One-time migration: adopt the API's last_run_at, never overwrite."""
        if key in self._entries:
            return
        self._set(key, at, pipeline_id)
        self._save()

    def record(self, key: str, at: datetime, pipeline_id: str = "") -> None:
        self._set(key, at, pipeline_id)
        self._save()

    def _set(self, key: str, at: datetime, pipeline_id: str) -> None:
        # Under the id as well while a file carries one: it is what an older
        # worker reads if the image is rolled back.
        self._entries[key] = at
        if pipeline_id and pipeline_id != key:
            self._entries[pipeline_id] = at

    def adopt_names(
        self, keys_by_name: dict[str, str], *, complete: bool = True
    ) -> None:
        """Move an entry a worker before ``dlt_name`` keys wrote under a
        file's name to the file's key, once.

        Must run before ``sync_ids`` and ``prune``. ``keys_by_name`` comes
        from the files, so it needs no API: a worker upgraded during an
        outage reads every pipeline's last run and fires nothing early. The
        name entry goes, so it can never be taken for a pipeline created
        under the name later. Both there: the later stamp. Only once
        (``_ADOPTED_KEY``): later, a name entry is this worker's own, for a
        file without a ``dlt_name`` line, and moving it to the key of a file
        that has one (a pipeline created again under the name) would hand
        the old pipeline's last run to the new one. Marked done only after
        a tick that read every file (``complete``): one that failed to parse
        keeps its name entry for the next.
        """
        if _ADOPTED_KEY in self._entries:
            return
        if complete:
            self._entries[_ADOPTED_KEY] = datetime.now(UTC)
        for name, key in keys_by_name.items():
            if key == name or name not in self._entries:
                continue
            stamp = self._entries.pop(name)
            current = self._entries.get(key)
            if current is None or stamp > current:
                self._entries[key] = stamp
        self._save()

    def sync_ids(self, keys_by_id: dict[str, str]) -> None:
        """Make each file's entry the one its ``id:`` has.

        Must run before ``prune``. ``keys_by_id`` comes from the ``id:``
        the files carry, so it needs no API. While files carry ids the id
        entry is the truth and the key's entry a copy of it:

        - state an older worker wrote (keyed by id) is found under the key;
        - a file that moved (new stem, same id) keeps its last run;
        - a file whose entry has no id entry (the pipeline was deleted and
          created again under that name: a new id) starts fresh.

        Both entries there with different stamps: the later one wins.
        """
        changed = False
        for pipeline_id, key in keys_by_id.items():
            if pipeline_id == key:
                continue
            stamp = self._entries.get(pipeline_id)
            if stamp is None:
                if self._entries.pop(key, None) is not None:
                    changed = True
                continue
            # Both there and apart (an operator's edit of one of them): the
            # later stamp, under both keys.
            current = self._entries.get(key)
            latest = stamp if current is None or stamp > current else current
            if current != latest or stamp != latest:
                self._entries[key] = latest
                self._entries[pipeline_id] = latest
                changed = True
        if changed:
            self._save()

    def prune(self, keep: set[str]) -> None:
        """Drop entries whose pipeline no longer has a definition file
        (``keep`` is the set of the files' keys and of the ids they carry)."""
        stale = [
            pid for pid in self._entries if pid not in keep and pid != _ADOPTED_KEY
        ]
        if not stale:
            return
        for pid in stale:
            del self._entries[pid]
        self._save()

    def _save(self) -> None:
        path = os.path.join(self._state_dir, _FILENAME)
        tmp_path = os.path.join(self._state_dir, _TMP_FILENAME)
        payload = {pid: at.isoformat() for pid, at in self._entries.items()}
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, sort_keys=True)
                f.write("\n")
            os.replace(tmp_path, path)
        except OSError:
            logger.exception(
                "Failed to persist %s — scheduling state is in-memory only "
                "until the next successful save",
                path,
            )
