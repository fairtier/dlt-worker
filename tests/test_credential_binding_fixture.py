"""workspace-api's shared credential-binding fixture, read the worker's way.

For each case workspace-api renders a pipeline file and binds the credentials
to a destination (tests/fixtures/credential_binding/cases.json, vendored by
scripts/vendor-binding-fixture.sh). The worker must read the file back to the
same source_config with its own YAML reader, and compute the same destination
from it: otherwise a pipeline is skipped, or every run of it refused.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from dlt_worker.credential_binding import destination
from dlt_worker.pipeline_files import _load_one

_CASES = json.loads(
    (Path(__file__).parent / "fixtures/credential_binding/cases.json").read_text(
        encoding="utf-8"
    )
)


@pytest.mark.parametrize("case", _CASES, ids=[c["name"] for c in _CASES])
def test_file_reads_back_and_binds_the_same(
    case: dict[str, Any], tmp_path: Path
) -> None:
    # Through the worker's own loader, as the files mode reads it.
    path = tmp_path / "fixture.yaml"
    path.write_text(case["file"], encoding="utf-8")
    cfg = _load_one(str(path))
    assert cfg is not None, "the worker skips this file"
    assert cfg.source_type == case["source_type"]
    assert cfg.source_config == case["source_config"]
    assert destination(cfg.source_type, cfg.source_config) == case["destination"]


def test_the_fixture_is_not_empty() -> None:
    assert len(_CASES) >= 10
