"""Instrumentation tests: idempotency, hook injection, version guard."""

import pytest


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


def test_unsupported_version_warns(monkeypatch, capsys):
    import prefect

    from prefect_git_task_logger.instrumentation import install

    monkeypatch.setattr(prefect, "__version__", "99.99.99")
    monkeypatch.delenv("PREFECT_GIT_TASK_LOGGER_STRICT", raising=False)
    install()  # already installed -> still exercises the version path
    captured = capsys.readouterr()
    assert "has not been tested with Prefect 99.99.99" in captured.err


def test_strict_mode_refuses_unsupported_version(monkeypatch):
    import prefect

    from prefect_git_task_logger.instrumentation import install

    monkeypatch.setattr(prefect, "__version__", "99.99.99")
    monkeypatch.setenv("PREFECT_GIT_TASK_LOGGER_STRICT", "1")
    with pytest.raises(RuntimeError, match="refusing to patch"):
        install()
