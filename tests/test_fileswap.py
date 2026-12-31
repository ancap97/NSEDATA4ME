"""The rename that ends every write, while another program holds the file."""

from __future__ import annotations

import os
import threading
import time
from collections import Counter

import pytest

import fileswap
from fileswap import replace_file


def held(code=5):
    e = PermissionError(13, "Access is denied")
    e.winerror = code
    return e


@pytest.fixture
def files(tmp_path):
    tmp, path = tmp_path / "abc.parquet.tmp", tmp_path / "abc.parquet"
    tmp.write_text("new")
    path.write_text("old")
    return tmp, path


def refuse(monkeypatch, error, times):
    """os.replace that raises error() on the first `times` calls; returns the call counter."""
    real, calls = os.replace, Counter()

    def replace(src, dst):
        calls["n"] += 1
        if calls["n"] <= times:
            raise error()
        real(src, dst)

    monkeypatch.setattr(os, "replace", replace)
    return calls


@pytest.mark.parametrize("code", fileswap.HELD_ERRORS)
def test_waits_until_the_file_is_free(files, monkeypatch, caplog, code):
    tmp, path = files
    monkeypatch.setattr(fileswap, "FIRST_WAIT_SECONDS", 0.001)
    calls = refuse(monkeypatch, lambda: held(code), times=3)
    replace_file(tmp, path)
    assert calls["n"] == 4 and path.read_text() == "new" and not tmp.exists()
    assert "abc.parquet was held by another program, replaced on attempt 4" in caplog.text


def test_gives_up_with_the_original_error_and_both_files_intact(files, monkeypatch):
    tmp, path = files
    monkeypatch.setattr(fileswap, "MAX_HOLD_SECONDS", 0.2)
    refuse(monkeypatch, held, times=10**6)
    with pytest.raises(PermissionError, match="Access is denied"):
        replace_file(tmp, path)
    assert path.read_text() == "old" and tmp.read_text() == "new"


@pytest.mark.parametrize("error", [lambda: OSError(28, "No space left on device"), lambda: PermissionError(13, "Permission denied")])
def test_a_real_fault_is_not_retried(files, monkeypatch, error):
    calls = refuse(monkeypatch, error, times=10**6)
    with pytest.raises(OSError):
        replace_file(*files)
    assert calls["n"] == 1


def test_a_file_that_is_really_open(files):
    """No simulation: on Windows an open file refuses the rename; elsewhere it succeeds at once."""
    tmp, path = files
    f = path.open("rb")
    if os.name == "nt":
        with pytest.raises(PermissionError) as e:
            os.replace(tmp, path)
        assert e.value.winerror in fileswap.HELD_ERRORS
    threading.Timer(0.3, f.close).start()
    started = time.monotonic()
    replace_file(tmp, path)
    assert path.read_text() == "new"
    assert os.name != "nt" or time.monotonic() - started >= 0.2
    f.close()
