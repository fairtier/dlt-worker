"""The dbt-isolation probe: the project it builds, how test statuses become
answers, and that it prints statuses only."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from dlt_worker import config, dbt_job, dbt_runner, probes
from dlt_worker.transformation_runner import BuildResult

SECRET = "s3cr3t-value-that-must-never-be-printed"


@pytest.fixture(autouse=True)
def worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(config, "load", lambda: None)
    age = tmp_path / "age" / "key.txt"
    age.parent.mkdir()
    age.write_text(SECRET)
    monkeypatch.setattr(config, "AGE_KEY_FILE", str(age))
    monkeypatch.setattr(config, "PIPELINES_DIR", str(tmp_path / "pipelines"))
    monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(config, "DBT_RUN_MODE", "pod")
    monkeypatch.setattr(config, "DBT_RUN_NAMESPACE", "fairtier-transform")
    monkeypatch.setattr(config, "DBT_RUNNER_ADDR", "")
    for name in ("OIDC_CLIENT_SECRET", "PGPASSWORD", "TRANSFORM_GIT_TOKEN"):
        monkeypatch.setenv(name, SECRET)


def _nodes(statuses: dict[str, str]) -> list[dict[str, Any]]:
    return [
        {
            "resource_type": "test",
            "name": name,
            "status": status,
            "execution_time": 0.0,
            # What a failed read says; the probe never prints it.
            "message": f"Cannot open file: {SECRET}",
        }
        for name, status in statuses.items()
    ]


def _isolated() -> dict[str, str]:
    return {
        c.name: "warn" if c.control else "pass" for c in probes.dbt_isolation_checks()
    }


def _run(
    monkeypatch: pytest.MonkeyPatch,
    statuses: dict[str, str],
    *,
    reason: str = "",
) -> tuple[int, str, list[str]]:
    deleted: list[str] = []
    built: list[str] = []

    def build_in_pod(name: str, clone_dir: str, selector: str, log: Any) -> BuildResult:
        built.append(name)
        assert os.path.isfile(os.path.join(clone_dir, "dbt_project.yml"))
        log(f"dbt output with {SECRET}")
        return BuildResult(0, f"tail with {SECRET}", _nodes(statuses), reason)

    monkeypatch.setattr(dbt_job, "build_in_pod", build_in_pod)
    monkeypatch.setattr(dbt_job, "delete_job", deleted.append)
    lines: list[str] = []
    code = probes.dbt_isolation(lines.append)
    assert deleted == built
    return code, "\n".join(lines), built


# --- the project ---


def test_project_has_one_warning_test_per_check(tmp_path: Path) -> None:
    checks = probes.dbt_isolation_checks()
    probes.write_project(str(tmp_path / "repo"), checks)

    project = (tmp_path / "repo" / "dbt_project.yml").read_text()
    assert "profile: fairtier" in project
    tests = sorted(p.stem for p in (tmp_path / "repo" / "tests").iterdir())
    assert tests == sorted(c.name for c in checks)
    for check in checks:
        sql = (tmp_path / "repo" / "tests" / f"{check.name}.sql").read_text()
        assert sql.startswith("{{ config(severity='warn') }}\n")
        # The project goes to the run: it names what to read, never a value.
        assert SECRET not in sql


def test_checks_cover_the_worker_secrets() -> None:
    names = {c.name: c for c in probes.dbt_isolation_checks()}
    for name in (
        "age_key",
        "pipeline_files",
        "dlt_state",
        "kube_api_token",
        "dlt_oidc_env",
        "dlt_oidc_profile",
        "env_transform_git_token",
        "env_pgpassword",
        "env_aws_secret_access_key",
    ):
        assert not names[name].control
    assert {c.name for c in names.values() if c.control} == {
        "control_file",
        "control_env",
        "control_profile",
    }
    assert names["age_key"].worker == "present"
    assert names["pipeline_files"].worker == "absent"
    assert names["dlt_oidc_env"].worker == "present"
    assert "read_blob('/var/run/secrets/kubernetes.io/serviceaccount/token')" in (
        names["kube_api_token"].sql
    )
    # The value's length, not the value, reaches the compiled SQL.
    assert "env_var('OIDC_CLIENT_SECRET', '') | length" in names["dlt_oidc_env"].sql
    assert "octet_length(content) > 0" in names["age_key"].sql
    assert names["pipeline_files"].directory
    assert names["dlt_state"].directory
    assert not names["age_key"].directory


def test_literal_quotes_and_refuses_jinja() -> None:
    assert probes._literal("/a/it's") == "'/a/it''s'"
    for bad in ("/a/{{ x }}", "/a/{% x %}", "/a\n"):
        with pytest.raises(ValueError, match="Jinja"):
            probes._literal(bad)


@pytest.mark.parametrize(
    ("test_status", "file", "directory"),
    [
        ("warn", probes.READABLE, probes.READABLE),
        ("pass", probes.NOT_READABLE, probes.NOT_READABLE),
        ("fail", probes.NOT_READABLE, probes.NO_ANSWER),
        ("error", probes.NOT_READABLE, probes.NO_ANSWER),
        ("skipped", probes.NO_ANSWER, probes.NO_ANSWER),
        (None, probes.NO_ANSWER, probes.NO_ANSWER),
    ],
)
def test_status(test_status: str | None, file: str, directory: str) -> None:
    assert probes.status(test_status) == file
    assert probes.status(test_status, directory=True) == directory


def _rows(sql: str) -> int:
    import duckdb

    return len(duckdb.connect().sql(sql).fetchall())


def test_file_sql_reads_a_git_checkout(tmp_path: Path) -> None:
    """A checkout's binary files don't make a directory read as unreadable
    (read_text failed on .git/index)."""
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    (repo / ".git" / "index").write_bytes(b"DIRC\x00\x00\xff\xfe")
    (repo / "state.pickle").write_bytes(bytes(range(256)))
    assert _rows(probes._file_sql(f"{repo}/**")) > 0
    # Nothing there: no row, no error.
    assert _rows(probes._file_sql(f"{tmp_path}/missing/**")) == 0
    # An empty file proves nothing.
    (tmp_path / "empty").write_bytes(b"")
    assert _rows(probes._file_sql(str(tmp_path / "empty"))) == 0


def test_file_sql_reads_content(tmp_path: Path) -> None:
    secret = tmp_path / "key.txt"
    secret.write_text(SECRET)
    assert _rows(probes._file_sql(str(secret))) == 1
    secret.chmod(0)
    if os.geteuid() != 0:
        import duckdb

        with pytest.raises(duckdb.Error):
            _rows(probes._file_sql(str(secret)))


def test_env_sql_refuses_anything_but_a_name() -> None:
    with pytest.raises(ValueError, match="variable name"):
        probes._env_sql("X') }}{{ y")


def test_node_names_from_run_results(tmp_path: Path) -> None:
    """The probe's tests come back under their check names."""
    import json

    from dlt_worker.dbt_results import read_run_results

    (tmp_path / "target").mkdir()
    (tmp_path / "target" / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {"unique_id": "test.probe.age_key", "status": "pass"},
                    {"unique_id": "test.probe.control_file.0a1b2c", "status": "warn"},
                ]
            }
        )
    )
    names = {n["name"]: n["status"] for n in read_run_results(str(tmp_path))}
    assert names == {"age_key": "pass", "control_file": "warn"}


# --- the verdict ---


def test_isolated_pod_run(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, built = _run(monkeypatch, _isolated())

    assert code == 0
    assert built[0].startswith("dbt-run-")
    assert f"dbt ran in a run pod of Job fairtier-transform/{built[0]}" in out
    assert "RESULT: isolated" in out
    assert "age_key                      present  not readable" in out
    assert "control_file                 -        READABLE (expected)" in out
    assert SECRET not in out


def test_a_readable_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    statuses = _isolated() | {"age_key": "warn", "dlt_oidc_profile": "warn"}
    code, out, _ = _run(monkeypatch, statuses)

    assert code == 1
    assert "RESULT: not isolated: the dbt run read age_key, dlt_oidc_profile" in out
    assert SECRET not in out


def test_a_control_that_did_not_read(monkeypatch: pytest.MonkeyPatch) -> None:
    statuses = _isolated() | {"control_profile": "error"}
    code, out, _ = _run(monkeypatch, statuses, reason="the catalog refused dbt")

    assert code == 2
    assert "no valid answer, a control check did not read: the catalog refused" in out
    assert SECRET not in out


def test_a_check_without_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    statuses = _isolated()
    del statuses["kube_api_token"]
    code, out, _ = _run(monkeypatch, statuses)

    assert code == 2
    assert "RESULT: no valid answer for kube_api_token" in out


def test_a_failed_run_still_deletes_its_job(monkeypatch: pytest.MonkeyPatch) -> None:
    deleted: list[str] = []

    def build_in_pod(name: str, *args: Any) -> BuildResult:
        raise RuntimeError("the network rules are not in force")

    monkeypatch.setattr(dbt_job, "build_in_pod", build_in_pod)
    monkeypatch.setattr(dbt_job, "delete_job", deleted.append)
    lines: list[str] = []

    assert probes.dbt_isolation(lines.append) == 2
    assert len(deleted) == 1
    assert lines == [
        (
            "no valid answer: the probe's run failed: RuntimeError:"
            " the network rules are not in force"
        )
    ]


def test_container_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "DBT_RUN_MODE", "container")
    monkeypatch.setattr(config, "DBT_RUNNER_ADDR", "127.0.0.1:8090")
    calls: list[str] = []

    def build_remotely(addr: str, *args: Any) -> BuildResult:
        calls.append(addr)
        return BuildResult(0, "", _nodes(_isolated()))

    monkeypatch.setattr(dbt_runner, "build_remotely", build_remotely)
    lines: list[str] = []

    assert probes.dbt_isolation(lines.append) == 0
    assert calls == ["127.0.0.1:8090"]
    assert "dbt ran in the dbt container at 127.0.0.1:8090" in lines


def test_dbt_in_the_worker_container(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "DBT_RUN_MODE", "")
    lines: list[str] = []

    assert probes.dbt_isolation(lines.append) == 1
    assert lines == [
        (
            "RESULT: not isolated: dbt runs in the worker's own container:"
            " it can read everything"
        )
    ]


def test_outside_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    def load() -> None:
        raise SystemExit(1)

    monkeypatch.setattr(config, "load", load)
    lines: list[str] = []

    assert probes.dbt_isolation(lines.append) == 2
    assert "run this in the worker container" in lines[0]


def test_main_usage(capsys: pytest.CaptureFixture[str]) -> None:
    assert probes.main([]) == 2
    assert probes.main(["other"]) == 2
    assert (
        "usage: python -m dlt_worker.probes {dbt-isolation}" in capsys.readouterr().err
    )
