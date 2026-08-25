"""Git metadata provider tests: covers the mandatory git scenario matrix."""

import subprocess
import sys

import pytest

from prefect_git_task_logger import git_metadata
from prefect_git_task_logger.git_metadata import (
    GitError,
    GitMetadata,
    collect_git_metadata,
    find_repo_root,
)


def git(*args, cwd):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path):
    """A plain branch repository with one commit."""
    git("init", "-b", "main", cwd=tmp_path)
    git("config", "user.email", "test@example.com", cwd=tmp_path)
    git("config", "user.name", "Test", cwd=tmp_path)
    (tmp_path / "file.txt").write_text("hello")
    git("add", ".", cwd=tmp_path)
    git("commit", "-m", "first commit", cwd=tmp_path)
    return tmp_path


def test_plain_branch(repo):
    meta = collect_git_metadata([str(repo)])
    assert meta is not None
    assert meta.branch == "main"
    assert meta.subject == "first commit"
    assert meta.commit and len(meta.commit) == 40
    assert meta.short_commit == meta.commit[:7]
    assert meta.dirty is False
    # no tags -> describe falls back to the (short) commit
    assert meta.describe and meta.describe.startswith(meta.short_commit)


def test_detached_head(repo):
    git("checkout", "--detach", "HEAD", cwd=repo)
    meta = collect_git_metadata([str(repo)])
    assert meta is not None
    assert meta.branch is None
    assert meta.commit is not None
    assert meta.subject == "first commit"


def test_dirty_repository(repo):
    (repo / "file.txt").write_text("modified")
    meta = collect_git_metadata([str(repo)])
    assert meta is not None
    assert meta.dirty is True
    assert meta.describe.endswith("-dirty")


def test_tagged_describe(repo):
    git("tag", "v1.4.2", cwd=repo)
    meta = collect_git_metadata([str(repo)])
    assert meta is not None
    assert meta.describe == f"v1.4.2"


def test_shallow_clone(repo, tmp_path):
    dest = tmp_path / "shallow"
    subprocess.run(
        ["git", "clone", "--depth", "1", str(repo), str(dest)],
        check=True,
        capture_output=True,
    )
    meta = collect_git_metadata([str(dest)])
    assert meta is not None
    assert meta.commit is not None
    assert meta.subject == "first commit"
    assert meta.dirty is False


def test_repository_without_commits(tmp_path):
    git("init", cwd=tmp_path)
    meta = collect_git_metadata([str(tmp_path)])
    assert meta is not None
    assert meta.commit is None
    assert meta.subject is None
    assert meta.branch is not None  # HEAD points at an unborn branch
    assert meta.dirty is False
    assert meta.format_log_lines() == ["git.branch=main", "git.dirty=false"]


def test_non_git_directory(tmp_path):
    assert find_repo_root(str(tmp_path)) is None
    assert collect_git_metadata([str(tmp_path)]) is None


def test_file_search_path_never_raises(tmp_path):
    file_path = tmp_path / "file.txt"
    file_path.write_text("content")

    assert collect_git_metadata([str(file_path)]) is None


def test_transient_repo_probe_failure_is_not_cached(tmp_path, monkeypatch):
    calls = 0

    def run_git(args, cwd, timeout):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise GitError("git timed out")
        return str(tmp_path)

    expected = GitMetadata(repo_root=str(tmp_path), commit="abc")
    monkeypatch.setattr(git_metadata, "_run_git", run_git)
    monkeypatch.setattr(git_metadata, "_collect", lambda root, timeout: expected)

    assert collect_git_metadata([str(tmp_path)]) is None
    assert collect_git_metadata([str(tmp_path)]) is expected
    assert calls == 2


def test_definite_non_repo_probe_is_negatively_cached(tmp_path, monkeypatch):
    calls = 0

    def run_git(args, cwd, timeout):
        nonlocal calls
        calls += 1
        raise GitError(
            "not a repository",
            returncode=128,
            stderr="fatal: not a git repository (or any parent)",
        )

    monkeypatch.setattr(git_metadata, "_run_git", run_git)

    assert collect_git_metadata([str(tmp_path)]) is None
    assert collect_git_metadata([str(tmp_path)]) is None
    assert calls == 1


def test_missing_git_executable(repo, monkeypatch):
    empty = repo / "empty-bin"
    empty.mkdir()
    monkeypatch.setenv("PATH", str(empty))
    assert collect_git_metadata([str(repo)]) is None


def test_cache_keyed_by_repo_root(repo):
    meta1 = collect_git_metadata([str(repo)])
    # mutate the repo: cached metadata must be returned (no re-collection)
    (repo / "file.txt").write_text("changed")
    meta2 = collect_git_metadata([str(repo)])
    assert meta1 is meta2


def test_multiple_repos_cached_independently(tmp_path):
    repo_a = tmp_path / "a"
    repo_b = tmp_path / "b"
    for name, repo in [("a", repo_a), ("b", repo_b)]:
        repo.mkdir()
        git("init", "-b", "main", cwd=repo)
        git("config", "user.email", "t@e.com", cwd=repo)
        git("config", "user.name", "T", cwd=repo)
        (repo / "f").write_text(name)
        git("add", ".", cwd=repo)
        git("commit", "-m", f"commit {name}", cwd=repo)

    meta_a = collect_git_metadata([str(repo_a)])
    meta_b = collect_git_metadata([str(repo_b)])
    assert meta_a is not meta_b
    assert meta_a.subject == "commit a"
    assert meta_b.subject == "commit b"
    assert meta_a.repo_root != meta_b.repo_root
