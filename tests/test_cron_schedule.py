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
    "05 007 * * *",
    "*/05 * * * *",
    # Both day fields restricted: a day matching either runs.
    "0 0 1,15 * mon",
    "0 0 */10 * 1-7/2",
    "*/20,5 0 1 * *",
    "1-5/2 * * * *",
    "0\t6 * * *",
]
INVALID = [
    # The forms croniter and the Console's preview read differently, which
    # workspace-api refuses since 0.108.0 (README "One schedule rule").
    "0 0 */3 * *,1",
    "* * *,1 * *",
    "0 0 * * 7/2",
    "5/10 * * * *",
    "0 0 * jan/2 *",
    "+5 * * * *",
    "*/+5 * * * *",
    "0 0 1-+3 * *",
    "0 0 * * FRİ",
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


def test_says_what_the_rule_is() -> None:
    assert "no * inside a list" in (cron_schedule.problem("0 0 */3 * *,1") or "")


def test_for_croniter_writes_numbers_plainly() -> None:
    assert cron_schedule.for_croniter("05 007 */010 jan *") == "5 7 */10 jan *"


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
    """croniter (7 and 8) reads a range whose ends are equal as ``*``."""
    assert cron_schedule.problem(schedule) is None
    assert cron_schedule.for_croniter(schedule) == want
    start = datetime(2026, 1, 1, tzinfo=UTC)
    nxt = croniter(cron_schedule.for_croniter("0 3-3 * * *"), start).get_next(datetime)
    assert (nxt.hour, nxt.minute) == (3, 0)


@pytest.mark.parametrize(
    ("schedule", "want"),
    [
        ("0 0 */3 * */1", "0 0 */3 * *"),
        ("0 0 */01 * */3", "0 0 * * */3"),
        ("0 0 */001 * 1", "0 0 * * 1"),
        ("*/1 * * * *", "* * * * *"),
        ("0 0 */1,5 * *", "0 0 */1,5 * *"),
    ],
)
def test_for_croniter_writes_a_step_of_one_as_a_star(schedule: str, want: str) -> None:
    assert cron_schedule.problem(schedule) is None
    assert cron_schedule.for_croniter(schedule) == want


def _days(schedule: str, n: int = 4) -> list[int]:
    it = croniter(
        cron_schedule.for_croniter(schedule), datetime(2026, 1, 1, tzinfo=UTC)
    )
    return [it.get_next(datetime).day for _ in range(n)]


def test_day_fields_are_ored_when_both_restrict() -> None:
    """The day rule the Console's preview shows (cron.ts dayMatches): with
    both day fields restricted a day matches on either, with one restricted
    on that one. croniter 8 changed what a ``*/N`` day field paired with one
    that covers every value does; these pin the rule on it."""
    # 1st of the month or a Monday (2026-01-05 is one).
    assert _days("0 0 1 * 1") == [5, 12, 19, 26]
    # Every third day from the 1st; the weekday field says nothing.
    assert _days("0 0 */3 * *") == [4, 7, 10, 13]
    assert _days("0 0 */3 * */1") == [4, 7, 10, 13]
    # Both restricted, one of them to every weekday: every day (croniter 7
    # fired on days 6, 11, 16, ...; the Console's preview says every day).
    assert _days("0 0 */5 * 0-6") == [2, 3, 4, 5]
    assert _days("0 0 1-31 * */2") == [2, 3, 4, 5]


# The Console's preview (console src/lib/cron.test.ts holds the same table)
# from the same moment: a difference is a schedule it shows wrong, the
# disagreement workspace-api's one schedule rule exists to rule out. Also a
# croniter upgrade that reads one of these otherwise fails here.
@pytest.mark.parametrize(
    ("schedule", "want"),
    [
        ("0 0 */10 * 1", ["08-03", "08-10", "08-11", "08-17"]),
        ("0 0 1,15 * mon", ["08-03", "08-10", "08-15", "08-17"]),
        ("0 0 1-31 * 1", ["08-03", "08-04", "08-05", "08-06"]),
        ("0 0 */1 * 1", ["08-03", "08-10", "08-17", "08-24"]),
        ("0 0 * * 5-7", ["08-07", "08-08", "08-09", "08-14"]),
        ("0 0 * * 1-7/2", ["08-03", "08-05", "08-07", "08-09"]),
        ("0 0 * * */3", ["08-05", "08-08", "08-09", "08-12"]),
        ("0 0 3-3 * *", ["08-03", "09-03", "10-03", "11-03"]),
    ],
)
def test_runs_when_the_console_previews(schedule: str, want: list[str]) -> None:
    assert cron_schedule.problem(schedule) is None
    it = croniter(
        cron_schedule.for_croniter(schedule),
        datetime(2026, 8, 2, 10, 17, 30, tzinfo=UTC),
    )
    runs = [it.get_next(datetime) for _ in range(4)]
    assert [r.strftime("%m-%d") for r in runs] == want
    assert all(r.year == 2026 and r.hour == 0 and r.minute == 0 for r in runs)
