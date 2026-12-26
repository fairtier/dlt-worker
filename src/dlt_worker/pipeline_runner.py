"""Constructs and executes dlt pipelines from PipelineConfig objects."""

from __future__ import annotations

import json
import logging
import os
import re
import traceback
import uuid
from contextlib import AbstractContextManager, nullcontext
from datetime import UTC, datetime
from typing import Any, cast

import dlt
from dlt.common.schema.typing import TMergeDispositionDict, TWriteDispositionConfig

from dlt_worker import (
    config,
    credential_binding,
    nested_merge_guard,
    paginator_fallback,
    pgurl,
    rest_api_config,
    scrub,
    source_config_check,
    telemetry,
)
from dlt_worker.api_client import PipelineConfig, PipelineRunReport, RunWarning
from dlt_worker.snapshot import trigger_snapshot

logger = logging.getLogger(__name__)


# The scrubber moved to dlt_worker.scrub so the source-test probe can use it
# without importing this module (and, with it, dlt). Re-exported under their
# old private names because everything here — and its tests — calls them that.
_MIN_SCRUB_LENGTH = scrub.MIN_SCRUB_LENGTH
_credential_values = scrub.credential_values
_scrub_credentials = scrub.scrub_credentials


def _count_rows(normalize_info: Any) -> int:
    """Count rows from normalize metrics, excluding dlt internal tables."""
    if not normalize_info:
        return 0
    rows = 0
    for metrics_list in normalize_info.metrics.values():
        for metrics in metrics_list:
            for table_name, table_metrics in metrics["table_metrics"].items():
                if table_name.startswith("_dlt_"):
                    continue
                count = table_metrics.items_count
                if isinstance(count, (int, float)):
                    rows += int(count)
    return rows


def _count_resumed_rows(load_info: Any, normalize_info: Any) -> int:
    """Count rows in loaded packages that this run's normalize step did not see.

    When a previous run died after normalize (an OOM kill, the deadline kill),
    dlt's ``run()`` loads the pending package and returns without extracting,
    so the trace has a load step and no normalize metrics for that package.
    Its rows are counted from the package's completed job files instead.
    Packages normalized in this run are skipped: ``_count_rows`` has them.
    """
    if not load_info:
        return 0
    normalized = set(normalize_info.metrics) if normalize_info else set()
    rows = 0
    for package in load_info.load_packages:
        if package.load_id in normalized:
            continue
        for job in package.jobs.get("completed_jobs", []):
            table_name = job.job_file_info.table_name
            if table_name.startswith("_dlt_"):
                continue
            rows += _count_job_file_rows(job.file_path, job.job_file_info.file_format)
    return rows


def _count_job_file_rows(path: str, file_format: str) -> int:
    """Rows in one normalized job file; 0 (logged) if it cannot be read.

    Iceberg tables are written from parquet; ``reference`` jobs only point at
    those files and carry no rows of their own. A missing file (dlt's
    ``delete_completed_jobs``) undercounts rather than failing a loaded run.
    """
    try:
        if file_format == "parquet":
            import pyarrow.parquet as pq

            return pq.ParquetFile(path).metadata.num_rows
        if file_format == "jsonl":
            from dlt.common.storages import FileStorage

            with FileStorage.open_zipsafe_ro(path) as f:
                return sum(1 for line in f if line.strip())
    except OSError as exc:
        logger.warning("Could not count rows in %s: %s", path, exc)
    return 0


def _extracted(pipeline: Any, prior_trace_id: str | None) -> bool:
    """Whether the ``run()`` that just returned extracted the data it was given.

    dlt 1.31's ``Pipeline.run()`` (dlt/pipeline/pipeline.py, the
    ``has_pending_data`` branch) normalizes and loads any pending packages
    left by an earlier run that died, and then RETURNS without extracting —
    it only logs a warning. Its trace then has no ``extract`` step: steps
    are ``load, run`` (or ``normalize, load, run``) instead of
    ``extract, normalize, load, run``.

    A trace that is not this call's (runtime tracing disabled, so
    ``last_trace`` is a stale one from disk) cannot answer; that is treated
    as extracted — the pre-fix behaviour — rather than risk a second run.
    """
    trace = pipeline.last_trace
    if trace is None or trace.transaction_id == prior_trace_id:
        logger.warning(
            "Pipeline %s: no trace for this run; cannot tell whether dlt "
            "extracted or only resumed pending packages",
            pipeline.pipeline_name,
        )
        return True
    return any(step.step == "extract" for step in trace.steps)


# dlt's load.workers: how many load jobs (one per destination table and file
# set) dlt runs at once in its thread pool. dlt's default is 20, and every
# Iceberg job holds a chunk of Arrow data plus PyIceberg's writer state, so a
# package of several tables loads them side by side in one 640Mi process.
# Measured at the dlt chart's limits (640Mi, 1 CPU): a sql_database pipeline
# of three 1M-row tables was OOM-killed with the default (634 MiB peak, the
# three loads started in the same second) and loaded with 1 (526 MiB), as did
# 3 x 3M rows (537 MiB). With 1 dlt runs the jobs one after another on the
# main thread (pool type "none"). An invariant of the worker, not a chart
# knob: the memory bound of the streamed load (iceberg_stream) holds per job.
LOAD_WORKERS = 1


def _one_load_job_at_a_time(pipeline_name: str | None) -> None:
    """Pin dlt's load.workers before a run, over whatever else is configured.

    dlt resolves the key first in the pipeline's own section
    (``<PIPELINE>__LOAD__WORKERS``) in every provider, then without it
    (``LOAD__WORKERS``); the environment is the first provider of each pass.
    Both environment keys are set, so neither a pipeline-named key nor a
    config file can widen it. Runs in the run child (or the worker itself with
    PIPELINE_SUBPROCESS=0, where it is the same value every time).
    """
    from dlt.common.configuration.providers import EnvironProvider

    value = str(LOAD_WORKERS)
    os.environ[EnvironProvider.get_key_name("workers", "load")] = value
    if pipeline_name:
        key = EnvironProvider.get_key_name("workers", pipeline_name, "load")
        os.environ[key] = value


def _run_once(
    pipeline: Any, source: Any, write_disp: TWriteDispositionConfig | None
) -> tuple[int, bool]:
    """One dlt ``run()``: returns (rows loaded, whether it extracted).

    ``write_disp`` None: run() gets no disposition and each resource keeps its
    own (rest_api, whose pipeline disposition is a resource default).
    """
    merging = nested_merge_guard.merging_resources(source, write_disp)
    if merging:
        # Before every run(): one that resumed an append can have just created
        # the tables.
        nested_merge_guard.check(pipeline, merging)

    prior = pipeline.last_trace
    prior_trace_id = prior.transaction_id if prior else None
    name = getattr(pipeline, "pipeline_name", None)
    _one_load_job_at_a_time(name if isinstance(name, str) else None)
    if write_disp is None:
        pipeline.run(source, table_format="iceberg")
    else:
        pipeline.run(source, write_disposition=write_disp, table_format="iceberg")

    # dlt types last_trace as Optional (dlt 1.31); a completed run()
    # always leaves one, but a missing trace still just counts zero.
    trace = pipeline.last_trace
    normalize_info = trace.last_normalize_info if trace else None
    load_info = trace.last_load_info if trace else None
    rows = _count_rows(normalize_info) + _count_resumed_rows(load_info, normalize_info)
    return rows, _extracted(pipeline, prior_trace_id)


def dlt_pipeline_name(cfg: PipelineConfig) -> str:
    """The name dlt knows the pipeline by, never just what the Console shows.

    dlt keys the pipeline's working directory, the state it restores from the
    destination (incremental cursors included) and, for a source without a
    schema of its own, the schema name by it, and refuses a name with
    ``. % { }`` and other characters a file name can't have. So the display
    name is not it: workspace-api writes a ``dlt_name`` into the file when it
    creates the pipeline (``pipeline_<id as hex>``) and never changes it, also
    not on a rename. A pipeline that already ran under its display name keeps
    that name as its ``dlt_name``, and with it its state.

    A file without one (written by hand, or by an older workspace-api) runs
    under its display name, as before, when dlt can use that as a name, and
    otherwise under the name derived from its id, which is what workspace-api
    gives such a pipeline when it takes the file over.
    """
    from dlt.common.storages import FileStorage

    if cfg.dlt_name:
        try:
            FileStorage.validate_file_name_component(cfg.dlt_name)
        except ValueError as exc:
            raise ValueError(
                f"Pipeline {cfg.name!r}: dlt_name {cfg.dlt_name!r} cannot be used as"
                f" the name of a dlt pipeline ({exc}). It names the pipeline's load"
                " state: put back the dlt_name the file had."
            ) from None
        return cfg.dlt_name
    legacy = cfg.display_name or cfg.name
    try:
        FileStorage.validate_file_name_component(legacy)
    except ValueError:
        return id_dlt_name(cfg.id)
    return legacy


def id_dlt_name(pipeline_id: str) -> str:
    """The dlt name of a pipeline workspace-api created: from its id, so it is
    a valid dlt name and schema name whatever the pipeline is called."""
    return "pipeline_" + uuid.UUID(pipeline_id).hex


def run_pipeline(cfg: PipelineConfig) -> PipelineRunReport:
    """Build and run a dlt pipeline from the given config. Returns a run report."""
    started_at = datetime.now(UTC)
    rows_loaded = 0
    # Rows of an earlier run's pending packages that this run's first dlt
    # run() loaded; None when it extracted normally (see _extracted).
    resumed_rows: int | None = None

    # The inner spans below are created with exception recording OFF on
    # purpose: a dlt source exception quotes config freely (SQLAlchemy puts
    # the whole connection URL in its message), and a span's recorded
    # exception is not something _scrub_credentials can reach. The one
    # message that lands on a span is the scrubbed one, set by hand.
    with (
        telemetry.tracer.start_as_current_span(
            "dlt_worker.pipeline.execute",
            attributes={
                telemetry.ATTR_PIPELINE_ID: cfg.id,
                telemetry.ATTR_PIPELINE_NAME: cfg.name,
                telemetry.ATTR_SOURCE_TYPE: cfg.source_type,
                telemetry.ATTR_DATASET: cfg.dataset_name,
                telemetry.ATTR_WRITE_DISPOSITION: cfg.write_disposition,
            },
            record_exception=False,
            set_status_on_exception=False,
        ) as span,
        _sql_writer_buffers(cfg),
    ):
        try:
            fallbacks: paginator_fallback.FallbackWatch | None = None
            if cfg.source_type != "rest_api":
                # The other source types, against workspace-api's published
                # schema: a key the worker does not read is refused, not
                # ignored (source_config_check). First, so a misspelt
                # bucket_url is named as such, not as a moved destination.
                source_config_check.check(cfg.source_type, cfg.source_config)
            # Before anything is built: a credential goes only to the
            # destination it was saved for, whatever the repo file says.
            credential_binding.check(
                cfg.source_type,
                cfg.source_config,
                cfg.source_credentials,
                served=cfg.served_destination,
            )
            if cfg.source_type == "rest_api":
                # Refused before anything is built: no dlt pipeline, no state,
                # no request. The message says what to change.
                fallbacks = paginator_fallback.FallbackWatch(_prepare_rest_api(cfg))

            # destination="filesystem" writes Iceberg files to S3; unrelated to
            # source_type="filesystem" which *reads* files from S3.
            pipeline = dlt.pipeline(
                pipeline_name=dlt_pipeline_name(cfg),
                destination="filesystem",
                dataset_name=cfg.dataset_name,
                pipelines_dir=config.DLT_STATE_DIR,
            )

            with telemetry.tracer.start_as_current_span(
                "dlt_worker.source.build",
                attributes={telemetry.ATTR_SOURCE_TYPE: cfg.source_type},
                record_exception=False,
                set_status_on_exception=False,
            ):
                source = _build_source(cfg)

            # Apply merge strategy when write_disposition is "merge" and
            # strategy is set
            write_disp: TWriteDispositionConfig | None = cfg.write_disposition
            if cfg.source_type == "rest_api":
                # Already in the source as resource_defaults.write_disposition:
                # run() must not override what a resource sets for itself.
                write_disp = None
            elif cfg.write_disposition == "merge" and cfg.merge_strategy:
                write_disp = TMergeDispositionDict(
                    disposition="merge",
                    strategy=cfg.merge_strategy,  # ty: ignore[invalid-argument-type]
                )

            # dlt's own extract/normalize/load stages live under this span;
            # it is where a run spends essentially all of its time.
            with (
                _observe(fallbacks),
                telemetry.tracer.start_as_current_span(
                    "dlt_worker.dlt.run",
                    attributes={telemetry.ATTR_PIPELINE_NAME: cfg.name},
                    record_exception=False,
                    set_status_on_exception=False,
                ),
            ):
                rows_loaded, extracted = _run_once(pipeline, source, write_disp)

            if not extracted:
                # The run() above only finished an earlier run's pending
                # packages. Run once more so this run delivers its own data
                # — otherwise a daily pipeline that failed yesterday would
                # load yesterday's data today and report success. The
                # source was never iterated, so it is reused as is; any
                # incremental cursor was already advanced locally by the
                # earlier extract, so nothing is extracted twice.
                resumed_rows = rows_loaded
                logger.warning(
                    "Pipeline %s: resumed %d rows of pending package(s) from an "
                    "earlier run; dlt did not extract this run's data — "
                    "running again to extract it",
                    cfg.name,
                    resumed_rows,
                )
                telemetry.add_event(
                    "pipeline.resumed_pending",
                    {telemetry.ATTR_ROWS: resumed_rows},
                )
                with (
                    _observe(fallbacks),
                    telemetry.tracer.start_as_current_span(
                        "dlt_worker.dlt.run",
                        attributes={
                            telemetry.ATTR_PIPELINE_NAME: cfg.name,
                            "dlt_worker.run.after_resume": True,
                        },
                        record_exception=False,
                        set_status_on_exception=False,
                    ),
                ):
                    fresh_rows, extracted = _run_once(pipeline, source, write_disp)
                rows_loaded += fresh_rows
                if not extracted:
                    # At most one extra run: dlt still found pending work,
                    # so something keeps leaving packages behind.
                    raise RuntimeError(
                        "dlt only loaded pending packages again and did not "
                        "extract this run's data; not retrying further"
                    )

            if resumed_rows is None:
                logger.info(
                    "Pipeline %s completed: %d rows loaded", cfg.name, rows_loaded
                )
            else:
                logger.info(
                    "Pipeline %s completed: %d rows loaded (%d resumed from "
                    "pending packages + %d extracted by this run)",
                    cfg.name,
                    rows_loaded,
                    resumed_rows,
                    rows_loaded - resumed_rows,
                )

            warnings = _scrubbed(
                fallbacks.warnings() if fallbacks is not None else [], cfg
            )
            _report_warnings(cfg.name, warnings)

            span.set_attribute(telemetry.ATTR_ROWS, rows_loaded)
            span.set_attribute(telemetry.ATTR_STATUS, "success")
            # What the run left resident is the number that decides whether
            # the next one gets OOM-killed (see run_isolation).
            span.set_attribute("dlt_worker.process.memory.rss", telemetry.rss_bytes())

            trigger_snapshot(cfg.name)

            return PipelineRunReport(
                pipeline_id=cfg.id,
                status="success",
                started_at=started_at.isoformat(),
                completed_at=datetime.now(UTC).isoformat(),
                rows_loaded=rows_loaded,
                warnings=warnings,
            )

        # Deliberately blind (BLE001): this is the child's outer boundary, and
        # anything a source, a destination or dlt itself raises has to come
        # back as a failed run report rather than a dead process.
        except Exception as exc:  # noqa: BLE001
            # Scrub the log too — the traceback quotes the same exception text.
            scrub_with = _scrub_set(cfg)
            logger.error(
                "Pipeline %s failed:\n%s",
                cfg.name,
                _scrub_credentials(traceback.format_exc(), scrub_with),
            )
            error_message = _scrub_credentials(_error_text(exc), scrub_with)
            if resumed_rows is not None:
                # The resumed packages ARE loaded (dlt marked them so); only
                # this run's own data failed. Say so, count what landed, and
                # snapshot the dlt state that now records them as loaded.
                error_message = (
                    f"the pending package(s) of an earlier run were loaded "
                    f"({resumed_rows} rows; they stay loaded), but extracting "
                    f"this run's data failed: {error_message}"
                )
                trigger_snapshot(cfg.name)
            span.set_attribute(telemetry.ATTR_STATUS, "failed")
            span.set_attribute(telemetry.ATTR_ROWS, rows_loaded)
            span.set_attribute("exception.type", type(exc).__name__)
            span.set_status(telemetry.error_status(error_message))
            return PipelineRunReport(
                pipeline_id=cfg.id,
                status="failed",
                started_at=started_at.isoformat(),
                completed_at=datetime.now(UTC).isoformat(),
                rows_loaded=rows_loaded,
                error_message=error_message,
            )


def _scrub_set(cfg: PipelineConfig) -> dict[str, Any]:
    """The credential values to scrub error text with. A rest_api pipeline's
    ``origins`` are addresses, not secrets: scrubbing them would hide the base
    URL from every one of its error messages; nor is the ``destination`` a
    filesystem or duckdb credential is bound to (credential_binding)."""
    if cfg.source_type == "rest_api":
        return rest_api_config.scrubbable(cfg.source_credentials)
    return credential_binding.without_binding(cfg.source_credentials)


def _observe(watch: paginator_fallback.FallbackWatch | None) -> Any:
    return nullcontext() if watch is None else paginator_fallback.observe(watch)


def _scrubbed(warnings: list[RunWarning], cfg: PipelineConfig) -> list[RunWarning]:
    """Warnings leave the box (API, workspace DB, Console) like an error
    message does, so they get the same scrub. Only built when there are any:
    the scrub set prepares a rest_api config again."""
    if not warnings:
        return warnings
    secrets = _scrub_set(cfg)
    return [
        RunWarning(
            code=w.code,
            message=_scrub_credentials(w.message, secrets),
            params={k: _scrub_credentials(v, secrets) for k, v in w.params.items()},
        )
        for w in warnings
    ]


def _report_warnings(pipeline_name: str, warnings: list[RunWarning]) -> None:
    """A run's warnings, besides the run report: logged and put on the span."""
    for warning in warnings:
        logger.warning("Pipeline %s: %s", pipeline_name, warning.message)
        telemetry.add_event(
            f"pipeline.{warning.code}", {"dlt_worker.warning": warning.message}
        )


def _error_text(exc: BaseException) -> str:
    """A failed run's error message: its root cause first, then exc's text.

    dlt wraps whatever a source or destination raised (PipelineStepFailed
    around ResourceExtractionError around the real error), and its text
    opens with a preamble that names no cause ("Pipeline execution failed
    at `step=extract` ... with exception:"). Every one-line view of a run's
    error reads the first line, so "<Type>: <message>" of the cause goes
    first; dlt's full text follows unchanged, for the Console's error view
    and the assistant's Explain. An exception dlt did not wrap is its own
    text.
    """
    text = str(exc)
    root = _root_cause(exc)
    if root is exc:
        return text
    message = str(root)
    cause = f"{type(root).__name__}: {message}" if message else type(root).__name__
    return f"{cause}\n\n{text}"


def _root_cause(exc: BaseException) -> BaseException:
    """The first exception in exc's chain that dlt did not raise — the
    source's, the driver's, the HTTP client's — or the innermost dlt one.

    Stopping at the first foreign exception keeps what the source chose to
    say: a source that wraps a KeyError in its own error means its own.
    """
    seen: set[int] = set()
    current = exc
    while type(current).__module__.split(".", 1)[0] == "dlt":
        seen.add(id(current))
        nxt = current.__cause__
        if nxt is None and not current.__suppress_context__:
            nxt = current.__context__
        if nxt is None or id(nxt) in seen:
            break
        current = nxt
    return current


def _build_source(cfg: PipelineConfig) -> Any:
    """Build a dlt source based on the pipeline's source_type."""
    if cfg.source_type == "rest_api":
        return _build_rest_api_source(cfg)
    if cfg.source_type == "sql_database":
        return _build_sql_database_source(cfg)
    if cfg.source_type == "filesystem":
        return _build_filesystem_source(cfg)
    if cfg.source_type == "google_sheets":
        return _build_google_sheets_source(cfg)
    if cfg.source_type == "duckdb":
        # Deferred import like the dlt sources above: duckdb costs real
        # memory and only the runs that use it should pay.
        from dlt_worker.duckdb_source import build_duckdb_source

        return build_duckdb_source(cfg)

    raise ValueError(f"Unsupported source type: {cfg.source_type}")


def _prepare_rest_api(cfg: PipelineConfig) -> dict[str, Any]:
    """The checked RESTAPIConfig with secrets resolved and the pipeline's
    disposition injected (rest_api_config); raises RestApiConfigError."""
    return rest_api_config.prepare(
        cfg.source_config,
        cfg.source_credentials,
        cfg.write_disposition,
        cfg.merge_strategy,
    )


def _build_rest_api_source(cfg: PipelineConfig) -> Any:
    """source_config IS a dlt RESTAPIConfig: checked, then handed over whole."""
    from dlt.sources.rest_api import rest_api_source
    from dlt.sources.rest_api.typing import RESTAPIConfig

    return rest_api_source(cast(RESTAPIConfig, _prepare_rest_api(cfg)))


# Moved to dlt_worker.pgurl so the source-test probe can normalize a URL
# without importing dlt; kept under its old name for every caller here.
_normalize_pg_connection_string = pgurl.normalize_pg_connection_string


def _build_sql_database_source(cfg: PipelineConfig) -> Any:
    from dlt.sources.sql_database import sql_database

    try:
        connection_string = _normalize_pg_connection_string(
            cfg.source_credentials["connection_string"]
        )
    except KeyError:
        raise ValueError(
            f"Pipeline {cfg.name!r}: source_credentials missing required 'connection_string'"
        ) from None

    src_cfg = cfg.source_config
    backend = _sql_database_backend(cfg)
    sizing = _sql_database_chunking(cfg)

    # Detailed per-table config with optional incremental loading
    tables_config = src_cfg.get("tables_config")
    if tables_config:
        if "tables" in src_cfg:
            logger.warning(
                "Pipeline %s: both 'tables' and 'tables_config' provided; "
                "'tables' will be ignored",
                cfg.name,
            )

        has_incremental = False
        table_names = []
        for tc in tables_config:
            if "name" not in tc:
                raise ValueError(
                    f"Pipeline {cfg.name!r}: tables_config entry missing required 'name'"
                )
            table_names.append(tc["name"])
            if "incremental" in tc:
                if "cursor_path" not in tc["incremental"]:
                    raise ValueError(
                        f"Pipeline {cfg.name!r}: incremental config for table "
                        f"{tc['name']!r} missing required 'cursor_path'"
                    )
                has_incremental = True

        if has_incremental and cfg.write_disposition == "replace":
            logger.warning(
                "Pipeline %s: incremental loading configured but write_disposition "
                "is 'replace' — rows will be replaced on every run; "
                "consider 'append' or 'merge'",
                cfg.name,
            )

        source = sql_database(
            credentials=connection_string,
            table_names=table_names,
            backend=backend,
            **sizing,
        )

        for tc in tables_config:
            if "incremental" in tc:
                inc = tc["incremental"]
                source.resources[tc["name"]].apply_hints(
                    incremental=dlt.sources.incremental(
                        cursor_path=inc["cursor_path"],
                        initial_value=inc.get("initial_value"),
                    ),
                )

        return source

    # Simple table list (full load)
    table_names = src_cfg.get("tables")
    return sql_database(
        credentials=connection_string,
        table_names=table_names,
        backend=backend,
        **sizing,
    )


def _sql_writer_buffers(cfg: PipelineConfig) -> AbstractContextManager[None]:
    """dlt's writer buffers sized to the chunks for the run of a sql_database
    pipeline (sql_chunks.writer_buffers), put back as they were after it."""
    if cfg.source_type != "sql_database":
        return nullcontext()
    from dlt_worker.sql_chunks import writer_buffers

    try:
        name: str | None = dlt_pipeline_name(cfg)
    except ValueError:
        # Outside the run's error handling: run_pipeline refuses the name
        # itself a moment later, with the message.
        name = None
    return writer_buffers(name)


def _sql_database_chunking(cfg: PipelineConfig) -> dict[str, Any]:
    """sql_database's chunks sized by bytes (sql_chunks), and at most
    ``source_config.chunk_size`` rows when the pipeline sets one.

    Without it the cap is dlt's own ``chunk_size``: its default of 50,000 or
    dlt config (``SOURCES__SQL_DATABASE__CHUNK_SIZE``), which is not the
    pipeline's and so is clamped without a warning.
    """
    from dlt_worker.sql_chunks import ByteBudgetTableLoader

    chunk_size = cfg.source_config.get("chunk_size")
    if chunk_size is None:
        return {"table_loader_class": ByteBudgetTableLoader}
    if (
        isinstance(chunk_size, bool)
        or not isinstance(chunk_size, int)
        or chunk_size < 1
    ):
        raise ValueError(
            f"Pipeline {cfg.name!r}: source_config.chunk_size must be a positive"
            f" integer, not {chunk_size!r}"
        )
    return {
        "chunk_size": chunk_size,
        "table_loader_class": ByteBudgetTableLoader.loader_class(
            explicit_chunk_size=True
        ),
    }


# How sql_database reads rows. Absent means sqlalchemy, permanently: a table one
# backend loaded keeps the column types it gave (pyarrow keeps Postgres numeric
# precision and adds no _dlt_load_id/_dlt_id), so the default can never move
# under an existing pipeline. New definitions are created with pyarrow, ~9.5x
# faster to extract (platform docs/dlt-architecture.md, Postgres at 10M rows).
SQL_DATABASE_BACKENDS = ("sqlalchemy", "pyarrow")


def _sql_database_backend(cfg: PipelineConfig) -> Any:
    backend = cfg.source_config.get("backend")
    if backend is None:
        return "sqlalchemy"
    if backend not in SQL_DATABASE_BACKENDS:
        raise ValueError(
            f"Pipeline {cfg.name!r}: source_config.backend must be one of"
            f" {', '.join(SQL_DATABASE_BACKENDS)}, not {backend!r}"
        )
    return backend


_SPREADSHEET_URL_RE = re.compile(r"/spreadsheets/d/([a-zA-Z0-9_-]+)")

# Google Sheets API v4; readonly scope — the worker never writes to sheets.
_SHEETS_API_BASE = "https://sheets.googleapis.com/v4/spreadsheets"
_SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"


def _spreadsheet_id(url_or_id: str) -> str:
    """Extract the spreadsheet ID from a docs.google.com URL, or pass an ID through."""
    m = _SPREADSHEET_URL_RE.search(url_or_id)
    return m.group(1) if m else url_or_id


def _raise_for_sheets_status(resp: Any, pipeline_name: str) -> None:
    """Like resp.raise_for_status(), but surface the Sheets API error message.

    requests' default HTTPError includes only the status + URL, discarding the
    JSON body where Google explains *why* (e.g. "Unable to parse range:
    Sheet1!A1:D" when a range names a tab that doesn't exist). Re-raise as a
    ValueError carrying that message so the failure is actionable.
    """
    if resp.ok:
        return
    message = ""
    try:
        message = resp.json().get("error", {}).get("message", "")
    except ValueError:
        message = (resp.text or "").strip()
    detail = f": {message}" if message else ""
    hint = ""
    if "unable to parse range" in message.lower():
        hint = (
            " — check that each range's tab name exists in the spreadsheet "
            "(tab names are case-sensitive; clear range_names to load every tab)"
        )
    raise ValueError(
        f"Pipeline {pipeline_name!r}: Google Sheets API returned "
        f"{resp.status_code}{detail}{hint}"
    )


def _range_table_name(range_name: str) -> str:
    """Derive a table name from a range: "Orders 2024!A1:D" -> "orders_2024"."""
    sheet = range_name.split("!", 1)[0].strip().strip("'")
    name = re.sub(r"[^a-zA-Z0-9]+", "_", sheet).strip("_").lower()
    return name or "sheet"


def _normalize_headers(header_row: list[Any]) -> list[str]:
    """First-row cells -> column names: blanks become col_N, duplicates get _N."""
    headers: list[str] = []
    seen: dict[str, int] = {}
    for i, cell in enumerate(header_row):
        name = str(cell).strip() if cell not in (None, "") else ""
        if not name:
            name = f"col_{i + 1}"
        count = seen.get(name, 0)
        seen[name] = count + 1
        if count:
            name = f"{name}_{count + 1}"
        headers.append(name)
    return headers


def _rows_to_records(
    pipeline_name: str, range_name: str, rows: list[list[Any]]
) -> list[dict[str, Any]]:
    """Header row + data rows -> dicts. Short rows are padded (the API omits
    trailing empty cells); cells beyond the header width are dropped; fully
    empty rows are skipped."""
    if len(rows) < 2:
        logger.warning(
            "Pipeline %s: range %r has a header but no data rows",
            pipeline_name,
            range_name,
        )
        return []
    headers = _normalize_headers(rows[0])
    records = []
    for row in rows[1:]:
        if all(cell in (None, "") for cell in row):
            continue
        padded = list(row) + [None] * (len(headers) - len(row))
        records.append(dict(zip(headers, padded)))
    return records


def _google_sheets_credentials(cfg: PipelineConfig) -> Any:
    """Build read-only Sheets credentials from either OAuth or a service-account
    key. Exactly one of the two credential methods must be present.
    """
    oauth = cfg.source_credentials.get("oauth")
    key_info = cfg.source_credentials.get("service_account_key")

    if oauth:
        from google.oauth2.credentials import Credentials as OAuthCredentials

        missing = [
            k
            for k in ("client_id", "client_secret", "refresh_token")
            if not oauth.get(k)
        ]
        if missing:
            raise ValueError(
                f"Pipeline {cfg.name!r}: source_credentials oauth missing "
                f"required {', '.join(missing)!r}"
            )
        # token=None forces AuthorizedSession to mint an access token from the
        # refresh token on the first request.
        return OAuthCredentials(
            None,
            refresh_token=oauth["refresh_token"],
            client_id=oauth["client_id"],
            client_secret=oauth["client_secret"],
            token_uri="https://oauth2.googleapis.com/token",
            scopes=[_SHEETS_SCOPE],
        )

    if key_info:
        from google.oauth2.service_account import Credentials

        if isinstance(key_info, str):
            key_info = json.loads(key_info)
        return Credentials.from_service_account_info(key_info, scopes=[_SHEETS_SCOPE])

    raise ValueError(
        f"Pipeline {cfg.name!r}: source_credentials missing required "
        "'oauth' or 'service_account_key'"
    )


def _build_google_sheets_source(cfg: PipelineConfig) -> Any:
    """Read spreadsheet ranges via the Sheets API into one resource per range.

    source_config: spreadsheet_url_or_id (required), range_names (optional —
    tab names, "Tab!A1:D" ranges, or named ranges; defaults to every tab).
    source_credentials carries exactly one method:
      - oauth: a delegated-user grant from the "Sign in with Google" flow —
        {client_id, client_secret, refresh_token}; the FairTier API injects the
        central client pair before serving. The easy path for ordinary users.
      - service_account_key: the GCP service-account key JSON (object or
        string); the spreadsheet must be shared read-only with the key's
        client_email. The advanced/automation path.
    The first row of each range is the header row.
    """
    from google.auth.transport.requests import AuthorizedSession

    src_cfg = cfg.source_config

    try:
        spreadsheet = src_cfg["spreadsheet_url_or_id"]
    except KeyError:
        raise ValueError(
            f"Pipeline {cfg.name!r}: source_config missing required "
            "'spreadsheet_url_or_id'"
        ) from None

    credentials = _google_sheets_credentials(cfg)
    session = AuthorizedSession(credentials)
    base = f"{_SHEETS_API_BASE}/{_spreadsheet_id(spreadsheet)}"

    range_names = src_cfg.get("range_names")
    if not range_names:
        resp = session.get(
            base, params={"fields": "sheets.properties.title"}, timeout=60
        )
        _raise_for_sheets_status(resp, cfg.name)
        range_names = [s["properties"]["title"] for s in resp.json().get("sheets", [])]
    if not range_names:
        raise ValueError(f"Pipeline {cfg.name!r}: spreadsheet has no sheets to load")

    # UNFORMATTED_VALUE keeps numbers/booleans typed; date/time cells come back
    # as locale-formatted strings (FORMATTED_STRING) instead of raw serials.
    resp = session.get(
        f"{base}/values:batchGet",
        params=[
            ("majorDimension", "ROWS"),
            ("valueRenderOption", "UNFORMATTED_VALUE"),
            ("dateTimeRenderOption", "FORMATTED_STRING"),
            *[("ranges", r) for r in range_names],
        ],
        timeout=300,
    )
    _raise_for_sheets_status(resp, cfg.name)
    value_ranges = resp.json().get("valueRanges", [])

    resources = []
    used: dict[str, int] = {}
    for range_name, value_range in zip(range_names, value_ranges):
        records = _rows_to_records(cfg.name, range_name, value_range.get("values", []))
        table = _range_table_name(range_name)
        count = used.get(table, 0)
        used[table] = count + 1
        if count:
            table = f"{table}_{count + 1}"
        resources.append(dlt.resource(records, name=table))
    return resources


def _reader_for(pipeline_name: str, file_glob: str) -> tuple[Any, dict[str, Any]]:
    """Pick the dlt reader transformer (and its kwargs) for a file glob.

    The format is chosen from the glob's extension, matching the FairTier API's
    upload allowlist: csv/tsv → read_csv, parquet → read_parquet,
    jsonl/ndjson → read_jsonl.
    """
    from dlt.sources.filesystem import read_csv, read_jsonl, read_parquet

    lower = file_glob.lower()
    if lower.endswith(".csv"):
        return read_csv, {}
    if lower.endswith(".tsv"):
        return read_csv, {"sep": "\t"}
    if lower.endswith(".parquet"):
        # Yield native pyarrow RecordBatches (use_pyarrow) rather than Python
        # lists of dicts, so dlt takes its Arrow-native path and skips the
        # single-threaded, row-by-row normalize — the bottleneck that made a
        # few-million-row parquet backfill take many minutes on the box's one
        # core. Larger batches cut per-batch overhead. Parquet is already typed
        # columnar data, so nothing is lost by keeping it in Arrow.
        #
        # chunksize == the downstream row-group cap so the whole Arrow pipeline
        # flows in uniform, memory-bounded chunks (see config.DATA_WRITER_CHUNK_ROWS
        # / iceberg_stream.py). Fall back to a bounded default when the row-group
        # cap is disabled (0): the reader must stay bounded regardless.
        chunk = config.DATA_WRITER_CHUNK_ROWS or 100_000
        return read_parquet, {"use_pyarrow": True, "chunksize": chunk}
    if lower.endswith((".jsonl", ".ndjson")):
        return read_jsonl, {}
    raise ValueError(
        f"Pipeline {pipeline_name!r}: unsupported file type in glob {file_glob!r}"
    )


def _http_file_resources(cfg: PipelineConfig, base_url: str) -> list[Any]:
    """Build resources for named files served over plain HTTP(S).

    This exists because dlt's own filesystem source cannot read a host that
    serves objects by key and refuses to list a directory — the shape of a
    public object-storage bucket. Both of its behaviours there are traps: a
    wildcard glob finds nothing and yields **zero rows without an error**,
    and an exact filename fails inside fsspec on a doubled URL scheme.

    So the file names are not discovered, they are declared: each table
    carries an explicit `files` list, and nothing here ever lists. That is
    also the only thing that CAN work — there is no listing to do.

    Reads stream through pyarrow's batch iterator at the same row cap as
    every other stage, so a multi-gigabyte file is bounded the same way a
    bucket-backed one is.
    """
    import fsspec

    tables = cfg.source_config.get("tables")
    if not tables:
        raise ValueError(
            f"Pipeline {cfg.name!r}: an http(s) bucket_url requires 'tables' with "
            f"an explicit 'files' list — a listing-less host cannot be globbed"
        )

    fs = fsspec.filesystem("http")
    resources = []
    for i, table in enumerate(tables):
        name = table.get("name")
        files = table.get("files")
        if not name:
            raise ValueError(f"Pipeline {cfg.name!r}: tables[{i}] missing 'name'")
        if not files:
            raise ValueError(
                f"Pipeline {cfg.name!r}: tables[{i}] missing 'files' — an http(s) "
                f"source names its files, it cannot discover them"
            )
        urls = [f"{base_url.rstrip('/')}/{f.lstrip('/')}" for f in files]
        resources.append(dlt.resource(_http_batches(cfg.name, fs, urls), name=name))
    return resources


def _http_batches(pipeline_name: str, fs: Any, urls: list[str]) -> Any:
    """Yield Arrow record batches from each named URL, one bounded batch at
    a time.

    A missing file is fatal. The caller *declared* this file, so quietly
    loading fewer rows than asked for is the one outcome worth ruling out —
    it is precisely the failure that made the glob path unusable here.
    """
    import pyarrow.csv as pacsv
    import pyarrow.parquet as pq

    chunk = config.DATA_WRITER_CHUNK_ROWS or 100_000

    def batches_for(url: str, handle: Any) -> Any:
        lower = url.lower()
        if lower.endswith(".parquet"):
            yield from pq.ParquetFile(handle).iter_batches(batch_size=chunk)
        elif lower.endswith((".csv", ".tsv")):
            # open_csv streams; read_csv would materialise the whole file.
            options = pacsv.ParseOptions(
                delimiter="\t" if lower.endswith(".tsv") else ","
            )
            reader = pacsv.open_csv(
                handle,
                read_options=pacsv.ReadOptions(block_size=1 << 20),
                parse_options=options,
            )
            yield from reader
        else:
            raise ValueError(
                f"Pipeline {pipeline_name!r}: unsupported file type over http(s): "
                f"{url!r} (expected .parquet, .csv or .tsv)"
            )

    def generator() -> Any:
        for url in urls:
            if not fs.exists(url):
                raise ValueError(f"Pipeline {pipeline_name!r}: {url} not found")
            with fs.open(url, "rb") as handle:
                yield from batches_for(url, handle)

    return generator


# Remote object stores and public HTTP(S) hosts only. fsspec would also take
# file:// or a bare path and read the worker's own filesystem (its state
# directory, the mounted service-account token, /proc) into a table.
_BUCKET_URL_SCHEMES = ("s3", "s3a", "r2", "gs", "gcs", "az", "abfs", "http", "https")


def _check_bucket_url(pipeline_name: str, bucket_url: Any) -> None:
    scheme, sep, rest = str(bucket_url).partition("://")
    if not sep or not rest or scheme.lower() not in _BUCKET_URL_SCHEMES:
        raise ValueError(
            f"Pipeline {pipeline_name!r}: bucket_url must be a URL with one of the "
            f"schemes {', '.join(_BUCKET_URL_SCHEMES)}; local paths are not read"
        )


def _check_file_glob(pipeline_name: str, field: str, glob: Any) -> None:
    """Refuse a glob that leaves bucket_url. dlt joins it onto the bucket
    with posixpath.join, so one that starts with "/" replaces the bucket and
    prefix outright, and the source's keys (a file upload's are the
    workspace's own storage keys) would read another bucket. The same rule
    as workspace-api's validateFileGlob, for a definition that arrives by git.
    """
    text = str(glob)
    if text.startswith("/") or "://" in text or ".." in text.split("/"):
        raise ValueError(
            f"Pipeline {pipeline_name!r}: {field} must be relative to "
            "bucket_url: no leading /, no .. and no URL"
        )


def _build_filesystem_source(cfg: PipelineConfig) -> Any:
    from dlt.common.configuration.specs.aws_credentials import AwsCredentials
    from dlt.sources.filesystem import filesystem

    creds = cfg.source_credentials
    src_cfg = cfg.source_config

    try:
        bucket_url = src_cfg["bucket_url"]
    except KeyError:
        raise ValueError(
            f"Pipeline {cfg.name!r}: source_config missing required 'bucket_url'"
        ) from None
    _check_bucket_url(cfg.name, bucket_url)

    # A public HTTP(S) host needs no credentials and cannot be listed, so it
    # takes a different path entirely — see _http_file_resources.
    if bucket_url.lower().startswith(("http://", "https://")):
        return _http_file_resources(cfg, bucket_url)

    for key in ("access_key_id", "secret_access_key"):
        if key not in creds:
            raise ValueError(
                f"Pipeline {cfg.name!r}: source_credentials missing required {key!r}"
            ) from None

    aws_creds = AwsCredentials(
        aws_access_key_id=creds["access_key_id"],
        aws_secret_access_key=creds["secret_access_key"],
        endpoint_url=creds.get("endpoint_url"),
        region_name=creds.get("region", "auto"),
    )

    # Tables mode (FairTier file drop): each entry maps files matching a glob
    # to one parsed table via the matching reader transformer. Without it, the
    # bare filesystem resource is returned unchanged — that loads file
    # *listings*, which is only useful for inventory-style pipelines.
    tables = src_cfg.get("tables")
    if not tables:
        file_glob = src_cfg.get("file_glob", "**/*")
        _check_file_glob(cfg.name, "file_glob", file_glob)
        return filesystem(
            bucket_url=bucket_url,
            file_glob=file_glob,
            credentials=aws_creds,
        )

    resources = []
    for i, table in enumerate(tables):
        for key in ("name", "file_glob"):
            if not table.get(key):
                raise ValueError(
                    f"Pipeline {cfg.name!r}: tables[{i}] missing required {key!r}"
                )
        _check_file_glob(cfg.name, f"tables[{i}].file_glob", table["file_glob"])
        reader, reader_kwargs = _reader_for(cfg.name, table["file_glob"])
        files = filesystem(
            bucket_url=bucket_url,
            file_glob=table["file_glob"],
            credentials=aws_creds,
        )
        resources.append((files | reader(**reader_kwargs)).with_name(table["name"]))
    return resources
