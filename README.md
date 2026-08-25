# prefect-git-task-logger

Zero-business-code-change extension for [Prefect](https://www.prefect.io) 3.x:
after `pip install`, every `FlowRun` automatically gets the current git
metadata (commit, branch, describe, dirty status...) written into **its own
Prefect logs** (visible in the Prefect UI), right when the flow enters the
`Running` state. Per-TaskRun logging is available via an opt-in switch.

## Usage

```bash
pip install prefect-git-task-logger
python your_flow.py   # business code stays 100% untouched
```

No imports, no decorators, no hooks, no init calls in business code.

## How it works

1. The wheel installs a `prefect_git_task_logger.pth` file into
   `site-packages`; Python executes it on every interpreter startup.
2. The bootstrap registers a lightweight import hook; when `prefect.tasks`
   is imported, `Task.__init__` (and `Flow.__init__` for the optional
   flow-level mode) is patched to append an `on_running` hook.
3. Prefect's official `call_hooks` runs the hook once the TaskRun is
   Running, inside the TaskRunContext — so `get_run_logger()` attributes the
   log to exactly that TaskRun.

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `PREFECT_GIT_LOG_FLOW_LEVEL` | `true` | Write git metadata to the FlowRun log at flow start |
| `PREFECT_GIT_LOG_TASK_LEVEL` | `false` | Also write git metadata to each TaskRun's own log |
| `PREFECT_GIT_LOG_EACH_ATTEMPT` | unset | Log on every retry attempt (default: once per run) |
| `PREFECT_GIT_TASK_LOGGER_DISABLED` | unset | Set to `1` to disable entirely |
| `PREFECT_GIT_TASK_LOGGER_STRICT` | unset | Refuse to patch untested Prefect versions |

## Granularity switches

- **Flow level (ON by default)**: one git metadata entry in the FlowRun's own
  log when the flow enters `Running`. Covers every flow, including flows
  without any `@task`. Implementation note: the flow engine fires
  `on_running` hooks before the FlowRunContext exists, so the hook builds the
  official `flow_run_logger` directly from the hook's `flow_run` argument
  instead of using `get_run_logger()`.
- **Task level (OFF by default)**: set `PREFECT_GIT_LOG_TASK_LEVEL=true` to
  additionally emit one entry per TaskRun into that TaskRun's own log.
- Both flags are evaluated at runtime, so they can be toggled per deployment
  without reinstalling the package.

## Safety guarantees

- The hook is fail-open: git failures produce a warning log, never a failed task.
- Git metadata is cached per repository root (one collection per repo per process).
- Concurrency-safe: relies on Prefect's own contextvars/TaskRunContext.
- Version-guarded: warns (or refuses in strict mode) on untested Prefect versions.

## Workers

The package must be installed in the **environment that actually executes the
flow run** — for Docker/Kubernetes workers this means the flow run image, not
only the worker host. See the project investigation doc for details.
