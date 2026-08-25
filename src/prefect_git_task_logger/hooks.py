"""The on_running hooks that emit git metadata into run logs.

Two granularities, both gated at runtime via environment variables:

- Flow level  (``PREFECT_GIT_LOG_FLOW_LEVEL``,  default ON)
- Task level  (``PREFECT_GIT_LOG_TASK_LEVEL``,  default OFF)
"""

from __future__ import annotations

import os
import threading
from collections import OrderedDict
from typing import Any

_TRUTHY = {"1", "true", "yes", "on"}
_FALSY = {"0", "false", "no", "off"}

# Upper bound for the "already logged" registry so long-lived worker
# processes do not grow without limit.
_MAX_SEEN_TASK_RUNS = 10_000

_seen_task_runs: "OrderedDict[Any, None]" = OrderedDict()
_seen_lock = threading.Lock()


def _env_flag(name: str, default: bool = False) -> bool:
    """Boolean env flag with an explicit default for unset/invalid values."""
    raw = os.environ.get(name, "").strip().lower()
    if raw in _TRUTHY:
        return True
    if raw in _FALSY:
        return False
    return default


def log_each_attempt() -> bool:
    """Mode A (true): log on every attempt. Mode B (false): once per TaskRun."""
    return _env_flag("PREFECT_GIT_LOG_EACH_ATTEMPT")


def log_flow_level() -> bool:
    """Flow-level logging, ON by default.

    Git metadata is written to the FlowRun logger when the flow enters
    Running. Covers flows that contain no ``@task`` at all.
    """
    return _env_flag("PREFECT_GIT_LOG_FLOW_LEVEL", default=True)


def log_task_level() -> bool:
    """Task-level logging, OFF by default.

    When enabled, git metadata is written to each TaskRun's own logger.
    """
    return _env_flag("PREFECT_GIT_LOG_TASK_LEVEL", default=False)


def _already_logged(task_run_id: Any) -> bool:
    with _seen_lock:
        if task_run_id in _seen_task_runs:
            return True
        _seen_task_runs[task_run_id] = None
        while len(_seen_task_runs) > _MAX_SEEN_TASK_RUNS:
            _seen_task_runs.popitem(last=False)
        return False


def _search_paths_for(task: Any) -> list:
    paths = [os.getcwd()]
    fn = getattr(task, "fn", None)
    code_file = getattr(getattr(fn, "__code__", None), "co_filename", None)
    if code_file:
        paths.append(os.path.dirname(os.path.abspath(code_file)))
    return paths


def emit_git_metadata(task: Any, task_run: Any, state: Any) -> None:
    """Hook injected into every Task's ``on_running_hooks``.

    Signature matches Prefect's state hooks: ``(task, task_run, state)``.
    Executed by ``BaseTaskRunEngine.call_hooks`` after the TaskRun entered
    the Running state and before the task function runs, with the
    TaskRunContext already active — so ``get_run_logger()`` returns a logger
    whose records are attributed to exactly this TaskRun.

    Task-level logging is OFF by default; enable with
    ``PREFECT_GIT_LOG_TASK_LEVEL=true`` (checked at runtime).

    The hook is strictly fail-open: any error is swallowed (Prefect's
    ``call_hooks`` also catches hook exceptions, this is defense in depth).
    """
    try:
        if not log_task_level():
            return
        _emit_git_metadata(task, task_run, state, run_kind="task run")
    except Exception:
        # Absolutely never let git collection break the business task.
        pass


def emit_git_metadata_flow(flow: Any, flow_run: Any, state: Any) -> None:
    """Hook injected into every Flow's ``on_running_hooks``.

    Same git collection as :func:`emit_git_metadata` but at Flow granularity.
    NB: unlike the task engine, the flow engine fires ``on_running`` hooks
    during ``begin_run`` *before* the FlowRunContext exists, so
    ``get_run_logger()`` cannot be used here — instead the official
    ``flow_run_logger`` factory is built directly from the hook's
    ``flow_run`` argument, which still attributes records to this FlowRun.

    ON by default; disable with ``PREFECT_GIT_LOG_FLOW_LEVEL=false``
    (checked at runtime so the flag can be toggled without reinstalling the
    patch). Covers flows that contain no ``@task`` at all.
    """
    try:
        if not log_flow_level():
            return

        logger = None
        run_id = getattr(flow_run, "id", None)
        if run_id is not None:
            try:
                from prefect.logging.loggers import flow_run_logger

                logger = flow_run_logger(flow_run_id=run_id, flow=flow)
            except Exception:
                logger = None
        if logger is None:
            # Cannot attribute the log to a FlowRun — skip silently.
            return

        _emit_git_metadata(flow, flow_run, state, run_kind="flow run", logger=logger)
    except Exception:
        # Absolutely never let git collection break the business flow.
        pass


def _emit_git_metadata(
    runner: Any,
    run: Any,
    state: Any,
    run_kind: str = "task run",
    logger: Any = None,
) -> None:
    if not state.is_running():
        return

    run_id = getattr(run, "id", None)
    if not log_each_attempt() and run_id is not None:
        if _already_logged(run_id):
            return

    if logger is None:
        try:
            from prefect.logging.loggers import get_run_logger

            logger = get_run_logger()
        except Exception:
            # No run context available — we cannot attribute the log, skip.
            return

    from prefect_git_task_logger.git_metadata import collect_git_metadata

    try:
        metadata = collect_git_metadata(_search_paths_for(runner))
    except Exception as exc:
        logger.warning(
            "prefect-git-task-logger: failed to collect git metadata: %s", exc
        )
        return

    if metadata is None:
        logger.warning(
            "prefect-git-task-logger: no git metadata available"
            " (not inside a git repository or git executable missing)"
        )
        return

    lines = metadata.format_log_lines()
    if not lines:
        logger.warning(
            "prefect-git-task-logger: git repository found at %s but no"
            " metadata could be collected (e.g. repository without commits)",
            metadata.repo_root,
        )
        return

    logger.info(
        "prefect-git-task-logger: git metadata for %s %s\n%s",
        run_kind,
        run_id,
        "\n".join(lines),
    )


def reset_seen_task_runs() -> None:
    """Clear the once-per-task-run registry (used by tests)."""
    with _seen_lock:
        _seen_task_runs.clear()
