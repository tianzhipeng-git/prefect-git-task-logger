"""End-to-end tests: real flows through the auto-installed instrumentation.

These tests run against the isolated ephemeral Prefect API configured in
conftest.py. They verify the acceptance criteria:

- git metadata appears in the TaskRun logs (via get_run_logger)
- logs are attributed to the correct task_run_id (no cross-talk)
- sync / async / submit / concurrent / retry / exception scenarios
- plugin failures never fail the business task
"""

import time

import pytest
from prefect import flow, task


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def assert_attribution(collector, expected_task_names):
    """Every git log record must belong to exactly the TaskRun it names."""
    git_records = collector.git_records()
    by_task_run = {}
    for record in git_records:
        record_task_run_id = getattr(record, "task_run_id", None)
        assert record_task_run_id, "git log record lacks task_run_id extra"
        # the message embeds the task run id it claims to describe
        assert record_task_run_id in record.getMessage(), (
            "git log message is not attributed to its own task run"
        )
        by_task_run.setdefault(record_task_run_id, []).append(record)

    task_names = {getattr(r, "task_name", None) for r in git_records}
    assert task_names == set(expected_task_names)
    return by_task_run


# ---------------------------------------------------------------------------
# sync / async / submit
# ---------------------------------------------------------------------------


def test_sync_tasks(task_level_logging, task_run_logs):
    @task
    def alpha():
        return 1

    @task
    def beta():
        return 2

    @flow
    def sync_flow():
        return alpha() + beta()

    assert sync_flow() == 3
    by_task_run = assert_attribution(task_run_logs, {"alpha", "beta"})
    assert len(by_task_run) == 2
    assert all(len(records) == 1 for records in by_task_run.values())


def test_async_task(task_level_logging, task_run_logs):
    @task
    async def async_alpha():
        return 42

    @flow
    async def async_flow():
        return await async_alpha()

    import asyncio

    assert asyncio.run(async_flow()) == 42
    by_task_run = assert_attribution(task_run_logs, {"async_alpha"})
    assert len(by_task_run) == 1


def test_submit_concurrent(task_level_logging, task_run_logs):
    @task
    def sleeper(i: int):
        time.sleep(0.05)
        return i

    @flow
    def concurrent_flow():
        futures = [sleeper.submit(i) for i in range(6)]
        return sum(f.result() for f in futures)

    assert concurrent_flow() == 15
    by_task_run = assert_attribution(task_run_logs, {"sleeper"})
    # 6 concurrent task runs -> 6 distinct TaskRun ids, exactly one log each
    assert len(by_task_run) == 6
    assert all(len(records) == 1 for records in by_task_run.values())


# ---------------------------------------------------------------------------
# mapped tasks
# ---------------------------------------------------------------------------


def test_mapped_tasks(task_level_logging, task_run_logs):
    @task
    def double(x: int):
        return x * 2

    @flow
    def mapped_flow():
        futures = double.map([1, 2, 3])
        return sum(f.result() for f in futures)

    assert mapped_flow() == 12
    by_task_run = assert_attribution(task_run_logs, {"double"})
    assert len(by_task_run) == 3
    assert all(len(records) == 1 for records in by_task_run.values())


# ---------------------------------------------------------------------------
# retry behavior
# ---------------------------------------------------------------------------


def test_retry_default_logs_once_per_task_run(task_level_logging, task_run_logs):
    attempts = {"n": 0}

    @task(retries=2, retry_delay_seconds=0)
    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise ValueError("boom")
        return "ok"

    @flow
    def retry_flow():
        return flaky()

    assert retry_flow() == "ok"
    assert attempts["n"] == 3
    by_task_run = assert_attribution(task_run_logs, {"flaky"})
    # Mode B (default): one TaskRun -> one git log, despite 3 attempts
    assert len(by_task_run) == 1
    (records,) = by_task_run.values()
    assert len(records) == 1


def test_retry_each_attempt_mode(task_level_logging, monkeypatch, task_run_logs):
    monkeypatch.setenv("PREFECT_GIT_LOG_EACH_ATTEMPT", "1")
    attempts = {"n": 0}

    @task(retries=2, retry_delay_seconds=0)
    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise ValueError("boom")
        return "ok"

    @flow
    def retry_flow():
        return flaky()

    assert retry_flow() == "ok"
    by_task_run = assert_attribution(task_run_logs, {"flaky"})
    assert len(by_task_run) == 1
    (records,) = by_task_run.values()
    # Mode A: one git log per attempt
    assert len(records) == 3


# ---------------------------------------------------------------------------
# failure / fail-open guarantees
# ---------------------------------------------------------------------------


def test_task_exception_still_logs_git_and_flow_continues(
    task_level_logging, task_run_logs
):
    @task
    def good():
        return 1

    @task
    def bad():
        raise RuntimeError("task failed")

    @flow
    def mixed_flow():
        good()
        return bad(return_state=True)

    state = mixed_flow(return_state=True)
    # the flow fails because a task failed, but nothing crashed
    assert state.is_failed()
    by_task_run = assert_attribution(task_run_logs, {"good", "bad"})
    assert len(by_task_run) == 2


def test_git_unavailable_warns_but_task_succeeds(
    task_level_logging, monkeypatch, task_run_logs
):
    from prefect_git_task_logger import git_metadata

    monkeypatch.setattr(git_metadata, "collect_git_metadata", lambda paths: None)

    @task
    def resilient():
        return "done"

    @flow
    def resilient_flow():
        return resilient()

    assert resilient_flow() == "done"
    warnings = [
        r
        for r in task_run_logs.records
        if "no git metadata available" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert task_run_logs.git_records() == []


def test_git_collection_exception_never_fails_task(
    task_level_logging, monkeypatch, task_run_logs
):
    from prefect_git_task_logger import git_metadata

    def explode(paths):
        raise RuntimeError("git exploded")

    monkeypatch.setattr(git_metadata, "collect_git_metadata", explode)

    @task
    def tough():
        return "alive"

    @flow
    def tough_flow():
        return tough()

    assert tough_flow() == "alive"
    warnings = [
        r
        for r in task_run_logs.records
        if "failed to collect git metadata" in r.getMessage()
    ]
    assert len(warnings) == 1


def test_missing_git_executable_task_succeeds(
    task_level_logging, monkeypatch, tmp_path, task_run_logs
):
    empty_bin = tmp_path / "bin"
    empty_bin.mkdir()
    monkeypatch.setenv("PATH", str(empty_bin))

    @task
    def no_git_task():
        return "ok"

    @flow
    def no_git_flow():
        return no_git_task()

    assert no_git_flow() == "ok"
    warnings = [
        r
        for r in task_run_logs.records
        if "no git metadata available" in r.getMessage()
    ]
    assert len(warnings) == 1


def test_non_git_directory_warns_but_task_succeeds(
    task_level_logging, monkeypatch, tmp_path, task_run_logs
):
    # Build a task whose source file lives outside any git repository, and
    # run the flow from a non-git cwd: both search paths fail to resolve.
    source = "def outside_task():\n    return 'outside'\n"
    namespace: dict = {}
    exec(compile(source, str(tmp_path / "outside.py"), "exec"), namespace)
    outside_task = task(namespace["outside_task"])

    @flow
    def outside_flow():
        return outside_task()

    monkeypatch.chdir(tmp_path)
    assert outside_flow() == "outside"
    warnings = [
        r
        for r in task_run_logs.records
        if "no git metadata available" in r.getMessage()
    ]
    assert len(warnings) == 1


# ---------------------------------------------------------------------------
# granularity switches (flow level ON by default, task level OFF by default)
# ---------------------------------------------------------------------------


def test_flow_level_enabled_by_default(flow_run_logs):
    @flow
    def taskless_flow():
        return "no tasks here"

    assert taskless_flow() == "no tasks here"
    records = flow_run_logs.git_records()
    assert len(records) == 1
    # attributed to the FlowRun it describes
    record_flow_run_id = getattr(records[0], "flow_run_id", None)
    assert record_flow_run_id, "flow-level git log lacks flow_run_id extra"
    assert record_flow_run_id in records[0].getMessage()
    assert "flow run" in records[0].getMessage()


def test_flow_level_explicit_disable(monkeypatch, flow_run_logs):
    monkeypatch.setenv("PREFECT_GIT_LOG_FLOW_LEVEL", "false")

    @flow
    def taskless_flow():
        return "no tasks here"

    assert taskless_flow() == "no tasks here"
    assert flow_run_logs.git_records() == []


def test_task_level_disabled_by_default(task_run_logs, flow_run_logs):
    @task
    def silent():
        return 1

    @flow
    def task_flow():
        return silent()

    assert task_flow() == 1
    # task level off by default: no TaskRun git logs...
    assert task_run_logs.git_records() == []
    # ...but the flow-level log is still emitted (on by default)
    assert len(flow_run_logs.git_records()) == 1


def test_both_levels_enabled(task_level_logging, flow_run_logs, task_run_logs):
    @task
    def unit():
        return 1

    @flow
    def mixed_granularity_flow():
        return unit() + unit()

    assert mixed_granularity_flow() == 2
    # one flow-level git log, one task-level git log per TaskRun
    assert len(flow_run_logs.git_records()) == 1
    assert len(task_run_logs.git_records()) == 2


def test_flow_level_with_options_no_duplicate(flow_run_logs):
    @flow
    def base_flow():
        return "ok"

    # with_options shares the parent hooks list; membership check must
    # prevent a second injection and therefore a second log.
    cloned = base_flow.with_options(name="cloned-flow")
    assert cloned() == "ok"
    assert len(flow_run_logs.git_records()) == 1
