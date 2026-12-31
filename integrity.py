"""Find what the corporate-action sources missed. sync.py runs this after every ingest.

The adjuster can only check actions it knows about. Three failures leave no trace there, and all
three were found in the store on 2026-12-29 while healthcheck.py said HEALTHY:

  1. adj_factor left behind. A sync that commits some days and then dies before its adjustment
     step never adjusts them: the next run starts at the first day not yet ingested, so an ex-date
     among the committed days is never looked at again. KMEW 2026-11-05 kept adj_factor 1.0 one
     day before its 5:1 split. Fixed here by comparing every stored factor with the one the
     actions table implies; sync.py recomputes the ones that differ.
  2. ISIN changed, nothing recorded. A new ISIN means a new face value or a rewritten share
     capital. NSE's corporate-actions feed omits some consolidations (CCAVENUE 2026-10-19) and
     lists insolvency capital reductions without a ratio (MELSTAR), so no source supplies a factor.
  3. NSE restated the base price. `prev_close` normally equals the last stored close. After a
     consolidation NSE publishes the restated price there (CCAVENUE: 13.83 -> 138.30).

2 and 3 are findings for a person: the ratio has to come from the company's filing. They go to
logs/integrity_review.csv, which is rewritten on every sync, so a finding stays until
manual_overrides.csv explains it, either with an `add` row (applies the factor) or with a
`reviewed` row (checked, nothing to apply).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import List, Set, Tuple

import numpy as np
import pandas as pd

from adjuster import ADJUSTING_TYPES, compute_adj_factor, load_manual_overrides
from config import ADJ_CHECK_HIGH, ADJ_CHECK_LOW, INTEGRITY_FILE
from storage import Store
from symbol_master import EntityResolver

logger = logging.getLogger("integrity")

# An ISIN change after a longer break than this is reported even if the price looks continuous:
# months of drift can hide a missed ratio (TANFACIND split 2:1 inside a 12-year break in which the
# price rose 250x). All 8 such changes in the store at 2026-12-28 were missed actions; the other
# 351 unadjusted ISIN changes had breaks of 26 days or less and are judged by their price step.
LONG_BREAK_DAYS = 30

# NSE's base price is only compared with our last close across breaks up to this long. A stock that
# returns after years elsewhere gets the other exchange's price as its base, which says nothing
# about a missed action. At 60 days the test selects 3 rows in the whole history, all real.
MAX_BASE_BREAK_DAYS = 60

# More securities than this left behind at once is not an interrupted sync (which misses the few
# actions of its committed days) but a damaged actions table, and recomputing from that would strip
# good factors from the store. 1,269 securities carry a factor, and no 30 days in the history have
# more than 28 ex-dates, so the two cases are far apart.
MAX_AUTO_REPAIR = 200

FINDING_COLUMNS = ["key", "date", "check", "break_days", "last_close", "nse_base", "close", "adjusted_ratio",
                   "old_isin", "new_isin", "issue"]
_READ_COLUMNS = ["date", "close", "prev_close", "adj_factor"]


@dataclass
class Audit:
    stale: Set[str]  # keys whose stored adj_factor differs from the actions table
    findings: pd.DataFrame  # price breaks no recorded action explains, FINDING_COLUMNS


def _read(store: Store, keys: List[str]) -> Tuple[pd.DataFrame, np.ndarray]:
    """_READ_COLUMNS of every security plus, per row, the position of its key in `keys`."""
    scanned = store.scan(keys, _READ_COLUMNS)
    if scanned is not None:
        return scanned
    frames, owners = [], []
    for i, key in enumerate(keys):
        df = store.read(key, columns=_READ_COLUMNS)
        if len(df):
            frames.append(df)
            owners.append(np.full(len(df), i, dtype=np.int64))
    if not frames:
        return pd.DataFrame(columns=_READ_COLUMNS), np.zeros(0, dtype=np.int64)
    return pd.concat(frames, ignore_index=True), np.concatenate(owners)


def audit(store: Store, actions: pd.DataFrame, resolver: EntityResolver) -> Audit:
    """Compare the whole store with the actions table. Reads only.

    Breaks are judged on the factors the table implies, not the stored ones, so the result is the
    same before and after sync.py applies them and one scan of the store is enough."""
    keys = store.list_keys()
    df, owner = _read(store, keys)
    if df.empty:
        return Audit(set(), pd.DataFrame(columns=FINDING_COLUMNS))
    day = df["date"].to_numpy(dtype="datetime64[D]")
    close = df["close"].to_numpy(dtype="float64")
    base = df["prev_close"].to_numpy(dtype="float64")
    stored = df["adj_factor"].to_numpy(dtype="float64")
    first = np.searchsorted(owner, np.arange(len(keys)), side="left")
    last = np.searchsorted(owner, np.arange(len(keys)), side="right")
    position = {k: i for i, k in enumerate(keys)}

    factor = np.ones(len(df))
    known = actions[actions["type"].isin(ADJUSTING_TYPES) & actions["factor"].notna() & actions["key"].notna()]
    for key, acts in known.groupby("key"):
        i = position.get(key)
        if i is not None:
            rows = slice(first[i], last[i])
            factor[rows] = compute_adj_factor(df["date"].iloc[rows], acts)
    # same tolerance as apply_adjustments, so everything reported here is something it rewrites
    differs = ~np.isclose(factor, stored, rtol=1e-9, atol=0)
    stale = {keys[i] for i in np.unique(owner[differs])}

    # consecutive rows of one security with no adjustment between them: row -> previous row
    row = np.flatnonzero(owner[1:] == owner[:-1]) + 1
    row = row[np.isclose(factor[row], factor[row - 1], rtol=1e-9, atol=0)]
    unadjusted = np.zeros(len(df), dtype=bool)
    unadjusted[row] = True

    isins = {}
    for key, entity in resolver.entities.items():
        i = position.get(key)
        if i is None:
            continue
        for old, new in zip(entity.isins, entity.isins[1:]):
            r = first[i] + int(np.searchsorted(day[first[i]:last[i]], np.datetime64(new.from_date, "D")))
            if r < last[i] and unadjusted[r]:
                isins[r] = (old.value, new.value)

    with np.errstate(divide="ignore", invalid="ignore"):
        move = close[row] / close[row - 1]
        restated = base[row] / close[row - 1]
        # the close has to follow the new base: on 2008-06-13 NSE printed wrong previous closes for
        # dozens of stocks that went on trading at their old price
        follows = np.abs(np.log(close[row] / base[row])) < np.abs(np.log(move))
    gap = (day[row] - day[row - 1]).astype(int)
    outside = (restated < ADJ_CHECK_LOW) | (restated > ADJ_CHECK_HIGH)
    rebased = set(row[outside & follows & (gap <= MAX_BASE_BREAK_DAYS)].tolist())

    found = []
    for r in sorted(set(isins) | rebased):
        ratio = close[r] / close[r - 1] * (factor[r - 1] / factor[r])
        days = int((day[r] - day[r - 1]).astype(int))
        reasons = []
        if r in isins:
            if not (ADJ_CHECK_LOW < ratio < ADJ_CHECK_HIGH):
                reasons.append(f"new ISIN and the price changed {ratio:.4g}x")
            elif days > LONG_BREAK_DAYS:
                reasons.append(f"new ISIN after {days} days without trades")
        if r in rebased:
            reasons.append(f"NSE restated the last close from {close[r - 1]:g} to {base[r]:g}")
        if not reasons:
            continue  # an ISIN change with a continuous price: nothing to explain
        old, new = isins.get(r, ("", ""))
        found.append({
            "key": keys[owner[r]], "date": str(day[r]), "check": "+".join((["ISIN"] if r in isins else []) + (["BASE"] if r in rebased else [])),
            "break_days": days, "last_close": close[r - 1], "nse_base": base[r], "close": close[r],
            "adjusted_ratio": round(float(ratio), 4), "old_isin": old, "new_isin": new,
            "issue": "; ".join(reasons) + "; no corporate action recorded",
        })
    return Audit(stale, pd.DataFrame(found, columns=FINDING_COLUMNS))


def reviewed(resolver: EntityResolver) -> Set[Tuple[str, str]]:
    """(key, ISO date) of every `reviewed` row in manual_overrides.csv."""
    m = load_manual_overrides()
    m = m[m["action"] == "reviewed"]
    return {(resolver.key_for_symbol(s) or s, d.date().isoformat()) for s, d in zip(m["symbol"], m["ex_date"])}


def drop_reviewed(rows: pd.DataFrame, date_column: str, done: Set[Tuple[str, str]]) -> pd.DataFrame:
    """`rows` without the (key, date) pairs a person has already checked."""
    if rows.empty or not done:
        return rows
    open_ = [(k, str(d)) not in done for k, d in zip(rows["key"], rows[date_column])]
    return rows[open_].reset_index(drop=True)


def save_findings(findings: pd.DataFrame) -> None:
    INTEGRITY_FILE.parent.mkdir(parents=True, exist_ok=True)
    findings.to_csv(INTEGRITY_FILE, index=False)


def problem_row(issue: str) -> pd.DataFrame:
    """A finding about the check itself, so that it reaches healthcheck.py and not only the log."""
    return pd.DataFrame([{"key": "*", "check": "FAILED", "issue": issue}], columns=FINDING_COLUMNS)
