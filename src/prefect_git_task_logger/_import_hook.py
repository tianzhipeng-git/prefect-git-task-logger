"""Deferred instrumentation via a ``sys.meta_path`` import hook.

When ``prefect.tasks`` or ``prefect.flows`` is about to be imported for the
first time, this finder delegates to the real finders, then wraps the returned
spec's loader so that ``instrumentation.install()`` runs immediately after the
module has finished executing. This avoids importing prefect at interpreter
startup (which would slow down every Python process in the environment).
"""

from __future__ import annotations

import sys
import types
from typing import Any, Optional

_TARGET_MODULES = {"prefect.tasks", "prefect.flows"}

_registered = False


class _PostImportLoader:
    """Loader wrapper that runs the instrumentation after exec_module."""

    def __init__(self, original: Any) -> None:
        self._original = original

    def create_module(self, spec: Any) -> Optional[types.ModuleType]:
        create = getattr(self._original, "create_module", None)
        if create is not None:
            return create(spec)
        return None

    def exec_module(self, module: types.ModuleType) -> None:
        self._original.exec_module(module)
        _install_fail_open()

    def __getattr__(self, name: str) -> Any:
        # Delegate anything else (get_filename, get_data, source accessors...)
        return getattr(self._original, name)


class _PrefectModuleFinder:
    """Meta path finder that intercepts imports of Prefect task/flow modules."""

    def find_spec(
        self,
        fullname: str,
        path: Any = None,
        target: Optional[types.ModuleType] = None,
    ) -> Any:
        if fullname not in _TARGET_MODULES:
            return None
        for finder in sys.meta_path:
            if finder is self:
                continue
            find_spec = getattr(finder, "find_spec", None)
            if find_spec is None:
                continue
            try:
                spec = find_spec(fullname, path, target)
            except Exception:
                continue
            if spec is not None and spec.loader is not None:
                spec.loader = _PostImportLoader(spec.loader)
                return spec
        return None


def _install_fail_open() -> None:
    try:
        from prefect_git_task_logger.instrumentation import install

        install()
    except Exception as exc:  # never break the user's import of prefect
        print(
            f"prefect-git-task-logger: failed to install instrumentation: {exc}",
            file=sys.stderr,
        )


def register_import_hook() -> None:
    global _registered
    if _registered:
        return
    sys.meta_path.insert(0, _PrefectModuleFinder())
    _registered = True
