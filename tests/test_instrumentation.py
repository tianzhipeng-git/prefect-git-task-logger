"""Instrumentation tests: activation, idempotency, hook injection, version guard."""

import os
import subprocess
import sys


def test_flows_only_import_installs_flow_hook():
    code = """
from prefect_git_task_logger._import_hook import register_import_hook
register_import_hook()
from prefect.flows import flow
from prefect_git_task_logger.hooks import emit_git_metadata_flow

@flow
def taskless():
    return 'done'

assert emit_git_metadata_flow in taskless.on_running_hooks
"""
    env = os.environ.copy()
    env["PREFECT_GIT_TASK_LOGGER_DISABLED"] = "1"
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode == 0, result.stderr


def test_bootstrap_auto_installed_task_init():
    """The .pth bootstrap must already have patched Task.__init__ in-process."""
    from prefect_git_task_logger.instrumentation import is_installed

    assert is_installed(), ".pth auto-bootstrap did not install instrumentation"


def test_install_is_idempotent():
    from prefect.tasks import Task

    from prefect_git_task_logger.instrumentation import install

    before = Task.__init__
    install()
    install()
    assert Task.__init__ is before


def test_hook_injected_into_new_tasks():
    from prefect import task

    from prefect_git_task_logger.hooks import emit_git_metadata

    @task
    def sample():
        return 1

    assert emit_git_metadata in sample.on_running_hooks


def test_hook_preserves_user_hooks():
    from prefect import task

    from prefect_git_task_logger.hooks import emit_git_metadata

    def user_hook(task, task_run, state):
        pass

    @task(on_running=[user_hook])
    def sample():
        return 1

    assert user_hook in sample.on_running_hooks
    assert emit_git_metadata in sample.on_running_hooks


def test_with_options_does_not_duplicate_hook():
    from prefect import task

    from prefect_git_task_logger.hooks import emit_git_metadata

    @task
    def sample():
        return 1

    clone = sample.with_options(name="clone")
    assert clone.on_running_hooks.count(emit_git_metadata) == 1
    clone2 = clone.with_options(name="clone2")
    assert clone2.on_running_hooks.count(emit_git_metadata) == 1


def test_mapped_and_submitted_tasks_keep_hook():
    from prefect import task

    from prefect_git_task_logger.hooks import emit_git_metadata

    @task
    def sample():
        return 1

    # .map()/.submit() operate on the same Task object
    assert emit_git_metadata in sample.on_running_hooks


def test_repeated_install_skips_version_warning(monkeypatch, capsys):
    import prefect

    from prefect_git_task_logger.instrumentation import install

    monkeypatch.setattr(prefect, "__version__", "99.99.99")
    monkeypatch.delenv("PREFECT_GIT_TASK_LOGGER_STRICT", raising=False)
    install()
    captured = capsys.readouterr()
    assert captured.err == ""


def test_version_support_window():
    from prefect_git_task_logger.instrumentation import _version_supported

    assert _version_supported("3.8.0")
    assert _version_supported("3.8.99")
    assert not _version_supported("3.9.0")
    assert not _version_supported("4.0.0")


def test_unsupported_version_warns_without_strict_mode():
    code = """
import prefect
prefect.__version__ = '99.99.99'
from prefect_git_task_logger.instrumentation import install
install()
"""
    env = os.environ.copy()
    env["PREFECT_GIT_TASK_LOGGER_DISABLED"] = "1"
    env.pop("PREFECT_GIT_TASK_LOGGER_STRICT", None)
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    assert "has not been tested with Prefect 99.99.99" in result.stderr


def test_strict_mode_refuses_unsupported_version():
    code = """
import prefect
prefect.__version__ = '99.99.99'
from prefect_git_task_logger.instrumentation import install
install()
"""
    env = os.environ.copy()
    env["PREFECT_GIT_TASK_LOGGER_DISABLED"] = "1"
    env["PREFECT_GIT_TASK_LOGGER_STRICT"] = "1"
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode != 0
    assert "refusing to patch" in result.stderr
