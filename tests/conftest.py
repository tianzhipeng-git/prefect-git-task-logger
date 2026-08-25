"""Shared fixtures: isolated ephemeral Prefect API + log capture."""

import logging
import os

import pytest


@pytest.fixture(scope="session", autouse=True)
def isolated_prefect(tmp_path_factory):
    """Point every test at a throwaway ephemeral Prefect API."""
    home = tmp_path_factory.mktemp("prefect-home")
    os.environ.pop("PREFECT_API_URL", None)
    os.environ.pop("PREFECT_API_KEY", None)
    os.environ["PREFECT_HOME"] = str(home)
    os.environ["PREFECT_SERVER_ANALYTICS_ENABLED"] = "false"
    yield


class LogCollector(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def git_records(self):
        return [r for r in self.records if "git.commit=" in r.getMessage()]

    def git_records_for(self, task_run_id: str):
        return [
            r
            for r in self.git_records()
            if getattr(r, "task_run_id", None) == str(task_run_id)
        ]


@pytest.fixture
def task_run_logs():
    """Capture everything logged to the prefect.task_runs logger."""
    collector = LogCollector()
    logger = logging.getLogger("prefect.task_runs")
    logger.addHandler(collector)
    try:
        yield collector
    finally:
        logger.removeHandler(collector)


@pytest.fixture
def flow_run_logs():
    """Capture everything logged to the prefect.flow_runs logger."""
    collector = LogCollector()
    logger = logging.getLogger("prefect.flow_runs")
    logger.addHandler(collector)
    try:
        yield collector
    finally:
        logger.removeHandler(collector)


@pytest.fixture
def task_level_logging(monkeypatch):
    """Enable task-level logging (off by default) for a single test."""
    monkeypatch.setenv("PREFECT_GIT_LOG_TASK_LEVEL", "true")


@pytest.fixture(autouse=True)
def reset_plugin_state(monkeypatch):
    """Make retry/dedup state predictable per test."""
    monkeypatch.delenv("PREFECT_GIT_LOG_EACH_ATTEMPT", raising=False)
    monkeypatch.delenv("PREFECT_GIT_LOG_FLOW_LEVEL", raising=False)
    monkeypatch.delenv("PREFECT_GIT_LOG_TASK_LEVEL", raising=False)
    from prefect_git_task_logger import git_metadata, hooks

    hooks.reset_seen_task_runs()
    git_metadata.clear_cache()
    yield
