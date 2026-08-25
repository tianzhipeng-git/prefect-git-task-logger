"""Auto-activation entrypoint executed from the installed ``.pth`` file.

The wheel installs ``prefect_git_task_logger.pth`` into the root of
``site-packages``. Python's ``site`` module executes every ``import ...``
line found in ``.pth`` files at interpreter startup, so this module runs in
every Python process of the environment — including the processes spawned
by Prefect workers to execute flow runs.

Activation is deferred until ``prefect.tasks`` or ``prefect.flows`` is actually
imported (see ``_import_hook``) so that processes which never use Prefect pay no
cost.
"""

from __future__ import annotations

import os
import sys

_DISABLED_VALUES = {"1", "true", "yes", "on"}


def _is_disabled() -> bool:
    return os.environ.get("PREFECT_GIT_TASK_LOGGER_DISABLED", "").strip().lower() in _DISABLED_VALUES


def activate() -> None:
    """Install instrumentation now, or defer until prefect is imported."""
    if _is_disabled():
        return

    if {"prefect.tasks", "prefect.flows"}.intersection(sys.modules):
        # Prefect is already loaded (e.g. manual activation from tests).
        from prefect_git_task_logger.instrumentation import install

        install()
        return

    from prefect_git_task_logger._import_hook import register_import_hook

    register_import_hook()


try:
    activate()
except Exception:  # pragma: no cover - must never break interpreter startup
    import traceback

    print(
        "prefect-git-task-logger: activation failed, continuing without it",
        file=sys.stderr,
    )
    traceback.print_exc()
