"""Move a finished temp file over the real one, waiting out a brief hold by another program.

Every file the sync writes is completed next to its target and then renamed over it. On Windows
that rename is refused while any other program has the target open, and OneDrive, antivirus
scanners and the search indexer open each file they see change. A store in a OneDrive folder
stopped 20 syncs this way between 2026-09-22 and 2026-12-11, each at a different security and
each in the middle of a day. The holds are short: the one that was timed ended within 0.06 s.

Trying again is safe because the rename is atomic: a refused attempt leaves the old file and the
finished temp file as they were.
"""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path

logger = logging.getLogger("fileswap")

# Windows error codes for "another program has this file open": 5 = access denied (the target is
# held), 32 = sharing violation (the temp file is held). Everything else - disk full, a missing
# file, a PermissionError on Linux or macOS, where open files can be replaced - is a real fault
# that waiting cannot cure.
HELD_ERRORS = (5, 32)

# How long one file may stay held before the sync gives up with the original error. Far longer than
# any hold seen, and still an end to a run that meets a lock which never clears (wrong permissions
# also report error 5).
MAX_HOLD_SECONDS = 60.0

# Waits double from the first value to the second: a scan of a 25-250 KB store file is over by the
# first or second attempt, and a hold that lasts the full minute costs about 35 attempts.
FIRST_WAIT_SECONDS = 0.05
MAX_WAIT_SECONDS = 2.0


def replace_file(tmp: Path, path: Path) -> None:
    """os.replace(tmp, path), repeated while another program holds one of the two files."""
    started = time.monotonic()
    wait = FIRST_WAIT_SECONDS
    attempts = 1
    while True:
        try:
            os.replace(tmp, path)
            break
        except PermissionError as e:
            held_for = time.monotonic() - started
            if getattr(e, "winerror", None) not in HELD_ERRORS:
                raise
            if held_for + wait > MAX_HOLD_SECONDS:
                logger.error("%s still held by another program after %d attempts in %.1f s", path.name, attempts, held_for)
                raise
        time.sleep(wait)
        wait = min(wait * 2, MAX_WAIT_SECONDS)
        attempts += 1
    if attempts > 1:
        logger.warning("%s was held by another program, replaced on attempt %d after %.2f s", path.name, attempts, time.monotonic() - started)
