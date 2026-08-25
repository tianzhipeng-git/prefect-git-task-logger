"""Git metadata collection via the ``git`` executable.

Design choices (see investigation notes):

- ``subprocess`` instead of GitPython/dulwich: zero extra dependencies,
  stable in Docker images that already ship git, and correct behavior for
  shallow clones and detached HEAD (both of which break or degrade
  GitPython features).
- Results are cached per repository root, because a single Python process
  may execute tasks from several repositories, and we must not pay 3-5
  subprocess calls per task run.
- Every failure mode raises ``GitError`` and is handled by callers as a
  warning: git collection must never fail a task.
"""

from __future__ import annotations

import os
import subprocess
import threading
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence

DEFAULT_TIMEOUT_SECONDS = 5.0

_CACHE_MAX_ENTRIES = 64

_cache: Dict[str, "GitMetadata"] = {}
_negative_cache: Dict[str, bool] = {}
_cache_lock = threading.Lock()


class GitError(RuntimeError):
    """Raised when a git command cannot be executed or fails."""

    def __init__(
        self,
        message: str,
        *,
        returncode: Optional[int] = None,
        stderr: str = "",
    ) -> None:
        super().__init__(message)
        self.returncode = returncode
        self.stderr = stderr


@dataclass(frozen=True)
class GitMetadata:
    repo_root: str
    commit: Optional[str] = None
    short_commit: Optional[str] = None
    subject: Optional[str] = None
    branch: Optional[str] = None
    describe: Optional[str] = None
    dirty: Optional[bool] = None

    def format_log_lines(self) -> List[str]:
        lines = []
        if self.commit:
            lines.append(f"git.commit={self.commit}")
        if self.short_commit:
            lines.append(f"git.short_commit={self.short_commit}")
        if self.branch:
            lines.append(f"git.branch={self.branch}")
        if self.describe:
            lines.append(f"git.describe={self.describe}")
        if self.subject:
            lines.append(f'git.subject="{self.subject}"')
        if self.dirty is not None:
            lines.append(f"git.dirty={str(self.dirty).lower()}")
        return lines


def _run_git(
    args: Sequence[str], cwd: str, timeout: float = DEFAULT_TIMEOUT_SECONDS
) -> str:
    try:
        completed = subprocess.run(
            ["git", *args],
            cwd=cwd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except (subprocess.SubprocessError, OSError, UnicodeDecodeError) as exc:
        raise GitError(f"git {' '.join(args)} failed to run: {exc}") from exc
    if completed.returncode != 0:
        stderr = (completed.stderr or "").strip()
        raise GitError(
            f"git {' '.join(args)} exited {completed.returncode}: {stderr}",
            returncode=completed.returncode,
            stderr=stderr,
        )
    return completed.stdout.strip()


def _find_repo_root(
    start_dir: str, timeout: float = DEFAULT_TIMEOUT_SECONDS
) -> str:
    return _run_git(
        ["rev-parse", "--show-toplevel"], cwd=start_dir, timeout=timeout
    )


def find_repo_root(
    start_dir: str, timeout: float = DEFAULT_TIMEOUT_SECONDS
) -> Optional[str]:
    """Return the repository root containing ``start_dir`` or None."""
    try:
        root = _find_repo_root(start_dir, timeout=timeout)
    except GitError:
        return None
    return root or None


def _is_not_repository_error(exc: GitError) -> bool:
    """Return whether git definitively reported that cwd is outside a repository."""
    return exc.returncode == 128 and "not a git repository" in exc.stderr.lower()


def _collect(root: str, timeout: float) -> GitMetadata:
    def optional(args: Sequence[str]) -> Optional[str]:
        try:
            return _run_git(args, cwd=root, timeout=timeout) or None
        except GitError:
            return None

    commit = optional(["rev-parse", "HEAD"])
    short_commit = commit[:7] if commit else optional(["rev-parse", "--short", "HEAD"])
    subject = optional(["log", "-1", "--pretty=%s"])
    # -q makes this fail silently on detached HEAD instead of writing to stderr
    branch = optional(["symbolic-ref", "--short", "-q", "HEAD"])
    describe = optional(["describe", "--always", "--tags", "--dirty"])

    dirty: Optional[bool] = None
    try:
        # NB: do not use optional() here — an empty porcelain output means a
        # clean worktree and must not collapse to None.
        status = _run_git(["status", "--porcelain"], cwd=root, timeout=timeout)
        dirty = bool(status)
    except GitError:
        dirty = None

    return GitMetadata(
        repo_root=root,
        commit=commit,
        short_commit=short_commit,
        subject=subject,
        branch=branch,
        describe=describe,
        dirty=dirty,
    )


def collect_git_metadata(
    search_paths: Sequence[str], timeout: float = DEFAULT_TIMEOUT_SECONDS
) -> Optional[GitMetadata]:
    """Collect git metadata for the first repository found among ``search_paths``.

    Returns None when none of the paths belongs to a git repository (or git
    is unavailable). Never raises.
    """
    root: Optional[str] = None
    for path in search_paths:
        if not path:
            continue
        path = os.path.abspath(path)
        with _cache_lock:
            if _negative_cache.get(path):
                continue
        try:
            found = _find_repo_root(path, timeout=timeout) or None
        except GitError as exc:
            found = None
            if _is_not_repository_error(exc):
                with _cache_lock:
                    _negative_cache[path] = True
                    if len(_negative_cache) > _CACHE_MAX_ENTRIES:
                        _negative_cache.pop(next(iter(_negative_cache)))
        if found:
            root = found
            break

    if root is None:
        return None

    with _cache_lock:
        cached = _cache.get(root)
    if cached is not None:
        return cached

    try:
        metadata = _collect(root, timeout=timeout)
    except Exception:
        # _collect is already defensive, but never let caching logic fail hard
        return None

    with _cache_lock:
        _cache[root] = metadata
        if len(_cache) > _CACHE_MAX_ENTRIES:
            _cache.pop(next(iter(_cache)))
    return metadata


def clear_cache() -> None:
    """Drop all cached metadata (used by tests)."""
    with _cache_lock:
        _cache.clear()
        _negative_cache.clear()
