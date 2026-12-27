"""The worker holds schedules to workspace-api's cron rule (cron_schedule)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from croniter import croniter

from dlt_worker import cron_schedule

# workspace-api's TestValidateCronSchedule, plus forms its pattern takes.
VALID = [
    "0 * * * *",
    "*/15 2-4 1,15 jan-mar mon-fri",
    "0 0 * * 7",
    "5 4 * * sun",
    "0 6 * * MON-FRI",
    "0 0 1 Jan,Jul *",
    "+5 007 * * *",
    "*/+5 * * * *",
    "1-5/2 * * * *",
    "0\t6 * * *",
]
INVALID = [
    "daily",
    "* * * *",
    "* * * * * *",
    "60 * * * *",
    "* 24 * * *",
    "* * 0 * *",
    "* * * 13 *",
    "*/0 * * * *",
    "5-1 * * * *",
    "0 0 * dec-jan *",
    "0 0 * * sat-sun",
    "* * * * funday",
    "@reboot",
    "@daily",
    "@HOURLY",
    # croniter takes all of these; workspace-api does not.
    "0 0 L * *",
    "0 0 * * 1#2",
    "0 0 ? * *",
    "0 0 6 * * *",
    "0 0 * * *\n",
    "0 0 * * *",
]


@pytest.mark.parametrize("schedule", VALID)
def test_takes_what_workspace_api_takes(schedule: str) -> None:
    assert cron_schedule.problem(schedule) is None
    # And croniter can then schedule it.
    croniter(cron_schedule.for_croniter(schedule), datetime(2026, 1, 1, tzinfo=UTC))


@pytest.mark.parametrize("schedule", INVALID)
def test_refuses_what_workspace_api_refuses(schedule: str) -> None:
    assert cron_schedule.problem(schedule)


def test_says_why() -> None:
    assert "shortcuts are not supported" in (cron_schedule.problem("@daily") or "")
    assert "range start is after its end" in (
        cron_schedule.problem("0 6-2 * * *") or ""
    )


def test_for_croniter_writes_numbers_plainly() -> None:
    assert cron_schedule.for_croniter("+5 007 */+10 jan *") == "5 7 */10 jan *"


@pytest.mark.parametrize(
    ("schedule", "want"),
    [
        ("0 3-3 * * *", "0 3 * * *"),
        ("0 0 * * 1-1,3", "0 0 * * 1,3"),
        ("45-45/5 * * * *", "45 * * * *"),
        ("0 0 * nov-11 *", "0 0 * 11 *"),
        ("0 0 * * sun-0", "0 0 * * 0"),
        ("0 15-16/3 * * *", "0 15-16/3 * * *"),
    ],
)
def test_for_croniter_writes_a_one_value_range_as_the_value(
    schedule: str, want: str
) -> None:
    """croniter 7 reads a range whose ends are equal as ``*``."""
    assert cron_schedule.problem(schedule) is None
    assert cron_schedule.for_croniter(schedule) == want
    start = datetime(2026, 1, 1, tzinfo=UTC)
    nxt = croniter(cron_schedule.for_croniter("0 3-3 * * *"), start).get_next(datetime)
    assert (nxt.hour, nxt.minute) == (3, 0)
