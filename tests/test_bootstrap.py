"""First-run snapshot fetch, against a local git repository that stands in for GitHub."""

from __future__ import annotations

import subprocess

import pytest

import bootstrap

HEADER = "symbol,ex_date,type,factor,action,note\n"
SNAPSHOT_ROWS = HEADER + "OLD,2024-01-02,SPLIT,2,add,in the snapshot\n"
MAIN_ROWS = SNAPSHOT_ROWS + "NEW,2026-10-19,CONSOLIDATION,0.1,add,committed on main after the snapshot\n"


def git(cwd, *args):
    identity = ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
    subprocess.run(["git", *identity, *args], cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def clone(tmp_path, data_dir, monkeypatch):
    """A repository without data, whose `origin` has a snapshot on the `data` branch."""
    remote = tmp_path / "remote"
    for name, text in {"meta.json": "{}", "store/abc.parquet": "x", "actions/manual_overrides.csv": SNAPSHOT_ROWS}.items():
        f = remote / "data" / name
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text)
    git(remote, "init", "-q", "-b", "data")
    git(remote, "add", "--all")
    git(remote, "commit", "-q", "-m", "snapshot")
    git(tmp_path, "init", "-q")
    git(tmp_path, "remote", "add", "origin", str(remote))
    monkeypatch.setattr(bootstrap, "ROOT_DIR", tmp_path)
    return data_dir


def test_first_run_keeps_the_overrides_committed_on_main(clone):
    overrides = clone / "actions" / "manual_overrides.csv"
    overrides.write_text(MAIN_ROWS)
    bootstrap.ensure_data()
    assert (clone / "store" / "abc.parquet").exists() and (clone / "meta.json").exists()
    assert overrides.read_text() == MAIN_ROWS


def test_first_run_takes_the_snapshot_overrides_when_the_clone_has_none(clone):
    bootstrap.ensure_data()
    assert (clone / "actions" / "manual_overrides.csv").read_text() == SNAPSHOT_ROWS


def test_existing_data_is_never_fetched_again(clone, monkeypatch):
    bootstrap.ensure_data()
    monkeypatch.setattr(bootstrap, "fetch_snapshot", lambda: pytest.fail("data is already present"))
    bootstrap.ensure_data()
