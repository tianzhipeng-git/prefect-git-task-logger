"""Runtime instrumentation: inject the git hook into every Task.

Injection point decision (see investigation notes): we patch
``prefect.tasks.Task.__init__`` to append our hook to ``on_running_hooks``.
This reuses Prefect's official hook machinery (``call_hooks``) end-to-end:

- ``Task.__init__`` is the single construction path for ``@task`` decorated
  functions and ``Task.with_options`` clones;
- ``call_hooks`` is invoked by both the sync and async task engines after
  the TaskRun entered Running, with TaskRunContext active;
- ``call_hooks`` already catches hook exceptions, so the hook can never
  fail a task (fail-open by construction);
- retried attempts re-enter Running and call hooks again, which lets us
  implement both "once per TaskRun" (default) and "each attempt" modes.
"""

from __future__ import annotations

import os
import sys
from typing import Any

# Prefect releases validated against this release of the package.
SUPPORTED_PREFECT_SPEC = ">=3.8.0,<3.9.0"

_INSTALLED_ATTR = "__prefect_git_task_logger_installed__"

_TRUTHY = {"1", "true", "yes", "on"}


def _strict_mode() -> bool:
    return os.environ.get("PREFECT_GIT_TASK_LOGGER_STRICT", "").strip().lower() in _TRUTHY


def _version_supported(version: str) -> bool:
    try:
        from packaging.specifiers import SpecifierSet
        from packaging.version import Version

        return Version(version) in SpecifierSet(SUPPORTED_PREFECT_SPEC)
    except Exception:
        return False


def install() -> None:
    """Patch prefect so every Task gets the git metadata hook. Idempotent."""
    import prefect
    from prefect.flows import Flow
    from prefect.tasks import Task

    if (
        getattr(Task.__init__, _INSTALLED_ATTR, False)
        and getattr(Flow.__init__, _INSTALLED_ATTR, False)
    ):
        return  # already patched (install() is idempotent)

    version = getattr(prefect, "__version__", "unknown")
    if not _version_supported(version):
        message = (
            f"prefect-git-task-logger has not been tested with Prefect {version}"
            f" (supported: {SUPPORTED_PREFECT_SPEC})."
        )
        if _strict_mode():
            raise RuntimeError(
                message + " PREFECT_GIT_TASK_LOGGER_STRICT is set; refusing to patch."
            )
        print(
            f"WARNING: {message} Attempting instrumentation anyway.",
            file=sys.stderr,
        )

    from prefect_git_task_logger.hooks import emit_git_metadata, emit_git_metadata_flow

    if not getattr(Task.__init__, _INSTALLED_ATTR, False):
        original_init = Task.__init__

        def patched_init(self: Any, *args: Any, **kwargs: Any) -> None:
            original_init(self, *args, **kwargs)
            try:
                hooks = self.on_running_hooks
                # ``with_options`` reuses the parent hooks list, so membership
                # checks keep repeated construction from duplicating the hook.
                if emit_git_metadata not in hooks:
                    hooks.append(emit_git_metadata)
            except Exception:
                # Never break Task construction because of the instrumentation.
                pass

        setattr(patched_init, _INSTALLED_ATTR, True)
        setattr(patched_init, "__wrapped__", original_init)
        Task.__init__ = patched_init

    # Optional flow-level logging: same official hook machinery on Flow.
    # The hook itself checks PREFECT_GIT_LOG_FLOW_LEVEL at runtime, so the
    # patch is always present but silent unless enabled (covers flows that
    # contain no ``@task`` at all).
    if not getattr(Flow.__init__, _INSTALLED_ATTR, False):
        original_flow_init = Flow.__init__

        def patched_flow_init(self: Any, *args: Any, **kwargs: Any) -> None:
            original_flow_init(self, *args, **kwargs)
            try:
                hooks = self.on_running_hooks
                if emit_git_metadata_flow not in hooks:
                    hooks.append(emit_git_metadata_flow)
            except Exception:
                # Never break Flow construction because of the instrumentation.
                pass

        setattr(patched_flow_init, _INSTALLED_ATTR, True)
        setattr(patched_flow_init, "__wrapped__", original_flow_init)
        Flow.__init__ = patched_flow_init

    print(
        f"prefect-git-task-logger: instrumentation installed (Prefect {version})",
        file=sys.stderr,
    )


def is_installed() -> bool:
    try:
        from prefect.tasks import Task
    except Exception:
        return False
    return getattr(Task.__init__, _INSTALLED_ATTR, False)
