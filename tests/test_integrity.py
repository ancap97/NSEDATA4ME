"""integrity.py and its place in sync.py: factors left behind, unrecorded actions, reviewed rows."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

import adjuster
import config
import healthcheck
import integrity
import scraper
import sync
from storage import Store
from symbol_master import EntityResolver
from tests import factory
from tests.fakes import FakeNSE, frozen_datetime, ist, publish

D = factory.DAYS
BASE = 20  # the database starts synced through D[19] = 2024-01-26 (Fri)
NEW_ISIN = "INE000A01029"


@pytest.fixture
def nse(data_dir, monkeypatch):
    factory.build_db(D[:BASE])
    FakeNSE.server = {}
    FakeNSE.requested = []
    FakeNSE.api_rows = factory.API_ACTIONS
    FakeNSE.holiday_list = {}
    monkeypatch.setattr(sync, "NSEClient", FakeNSE)

    def run(now, **kw):
        clock = frozen_datetime(now)
        monkeypatch.setattr(sync, "datetime", clock)
        monkeypatch.setattr(scraper, "datetime", clock)
        return sync.run_sync(progress=lambda *a: None, **kw)

    return run


def audit():
    return integrity.audit(Store(), adjuster.load_actions(), EntityResolver.load())


def factors(key):
    return Store().read(key).set_index("date")["adj_factor"]


def findings():
    return pd.read_csv(config.INTEGRITY_FILE)


def override(*rows):
    head = "symbol,ex_date,type,factor,action,note"
    config.MANUAL_OVERRIDES_FILE.write_text("\n".join([head, *rows]) + "\n")


def consolidated(rows, times=10, isin=NEW_ISIN, base=True):
    """AAA after a consolidation: price x10, NSE's previous close restated, new ISIN."""
    out = []
    for r in rows:
        if r["symbol"] == "AAA":
            r = dict(r, isin=isin, **{c: round(r[c] * times, 2) for c in ("open", "high", "low", "close")})
            if base:
                r["prev_close"] = round(r["prev_close"] * times, 2)
        out.append(r)
    return out


# ------------------------------------------------------------------ the audit itself


def test_clean_database_has_nothing_to_report(data_dir):
    factory.build_db()
    a = audit()
    assert a.stale == set() and a.findings.empty and list(a.findings.columns) == integrity.FINDING_COLUMNS


def test_empty_store(data_dir):
    a = integrity.audit(Store(), adjuster.load_actions(), EntityResolver())
    assert a.stale == set() and a.findings.empty


def test_file_by_file_fallback_gives_the_same_result(data_dir, monkeypatch):
    factory.build_db()
    df = Store().read("AAA")
    df.loc[2, "adj_factor"] = 1.0
    Store().write("AAA", df)
    fast = audit()
    monkeypatch.setattr(Store, "scan", lambda self, *a, **kw: None)
    slow = audit()
    assert fast.stale == slow.stale == {"AAA"}
    pd.testing.assert_frame_equal(fast.findings, slow.findings)


def test_wrong_previous_close_alone_is_not_a_finding(data_dir):
    # 2008-06-13: NSE printed wrong previous closes while the stocks went on at their old price
    factory.build_db()
    df = Store().read("AAA")
    df.loc[10, "prev_close"] *= 5
    Store().write("AAA", df)
    assert audit().findings.empty


def test_new_isin_after_a_long_break_is_reported_even_without_a_price_step(data_dir):
    factory.build_db()
    r = EntityResolver.load()
    df = Store().read("AAA")
    last = df.iloc[-1]
    back = last["date"] + pd.Timedelta(days=integrity.LONG_BREAK_DAYS + 1)
    row = last.to_dict() | {"date": back, "isin": NEW_ISIN, "prev_close": last["close"]}
    Store().append("AAA", pd.DataFrame([row]))
    r.resolve_day(pd.DataFrame([{"symbol": "AAA", "series": "EQ", "isin": NEW_ISIN}]), back.date())
    a = integrity.audit(Store(), adjuster.load_actions(), r)
    assert list(a.findings["key"]) == ["AAA"] and a.findings.at[0, "check"] == "ISIN"
    assert "without trades" in a.findings.at[0, "issue"]


# ------------------------------------------------------------------ inside sync.py


def test_factor_left_behind_by_a_crashed_sync_is_repaired(nse, monkeypatch):
    """KMEW, 18-Nov-2026: the run committed the days around an ex-date and died before adjusting;
    the next run began after the ex-date and never looked back."""
    for d in (date(2024, 1, 29), date(2024, 1, 30), date(2024, 1, 31), date(2024, 2, 1)):
        publish(d)
    real = sync.sync_actions
    monkeypatch.setattr(sync, "sync_actions", lambda *a, **kw: (_ for _ in ()).throw(PermissionError("WinError 5")))
    with pytest.raises(PermissionError):
        nse(ist(2024, 2, 1, 19, 0))
    assert factors("BBB")["2024-01-31"] == 1.0  # committed, unadjusted, one day before the bonus

    monkeypatch.setattr(sync, "sync_actions", real)
    publish(date(2024, 2, 2))
    s = nse(ist(2024, 2, 2, 19, 0))
    assert s["ingested"] == ["2024-02-02"] and s["factors_repaired"] == ["BBB"]
    f = factors("BBB")
    assert f[:"2024-01-31"].eq(2.0).all() and f["2024-02-01":].eq(1.0).all()
    assert audit().stale == set() and s["integrity_findings"] == 0


def test_too_many_differences_are_reported_not_rewritten(nse, monkeypatch):
    monkeypatch.setattr(integrity, "MAX_AUTO_REPAIR", 0)
    df = Store().read("AAA")
    df["adj_factor"] = 1.0
    Store().write("AAA", df)
    publish(date(2024, 1, 29))
    s = nse(ist(2024, 1, 29, 19, 0))
    assert s["factors_repaired"] == [] and factors("AAA").eq(1.0).all()
    assert "actions.parquet" in findings().at[0, "issue"]


def test_unrecorded_consolidation_is_found_then_fixed_by_an_override(nse):
    publish(date(2024, 1, 29), mutate=consolidated)
    s = nse(ist(2024, 1, 29, 19, 0))
    f = findings()
    assert s["integrity_findings"] == 1
    assert (f.at[0, "key"], f.at[0, "date"], f.at[0, "check"]) == ("AAA", "2024-01-29", "ISIN+BASE")
    assert healthcheck._csv_rows(config.INTEGRITY_FILE) == 1

    override("AAA,2024-01-29,CONSOLIDATION,0.1,add,FV 1 -> 10")
    publish(date(2024, 1, 30), mutate=consolidated)
    s = nse(ist(2024, 1, 30, 19, 0))
    assert s["integrity_findings"] == 0 and findings().empty and s["warnings"] == 0
    f = factors("AAA")  # split 2:1 on 2024-01-08 and the consolidation
    assert np.allclose(f[:"2024-01-05"], 0.2) and np.allclose(f["2024-01-08":"2024-01-26"], 0.1)
    assert f["2024-01-29":].eq(1.0).all()


def test_base_price_test_works_without_an_isin_change(nse):
    publish(date(2024, 1, 29), mutate=lambda rows: consolidated(rows, isin="INE000A01011"))
    nse(ist(2024, 1, 29, 19, 0))
    assert list(findings()["check"]) == ["BASE"]


def test_reviewed_row_closes_a_finding_and_changes_no_price(nse):
    publish(date(2024, 1, 29), mutate=consolidated)
    nse(ist(2024, 1, 29, 19, 0))
    before = factors("AAA")
    override("AAA,2024-01-29,,,reviewed,old shares cancelled for nothing")
    publish(date(2024, 1, 30), mutate=consolidated)
    s = nse(ist(2024, 1, 30, 19, 0))
    assert s["integrity_findings"] == 0 and findings().empty
    assert factors("AAA")[before.index].equals(before)


def test_reviewed_row_silences_only_its_own_adjustment_warning(nse):
    wrong = ["AAA,2024-01-29,CONSOLIDATION,0.1,add,x", "MIG,2024-01-29,CONSOLIDATION,0.1,add,x"]
    override(*wrong)
    publish(date(2024, 1, 29))
    assert nse(ist(2024, 1, 29, 19, 0))["warnings"] == 2  # the prices did not move
    override(*wrong, "AAA,2024-01-29,,,reviewed,checked")
    publish(date(2024, 1, 30))
    nse(ist(2024, 1, 30, 19, 0))
    assert list(pd.read_csv(config.ADJ_WARNINGS_FILE)["key"]) == ["MIG"]


def test_a_fault_in_the_check_never_stops_the_adjustments(nse, monkeypatch):
    monkeypatch.setattr(integrity, "audit", lambda *a, **kw: 1 / 0)
    for d in (date(2024, 1, 29), date(2024, 1, 30), date(2024, 1, 31), date(2024, 2, 1)):
        publish(d)
    s = nse(ist(2024, 2, 1, 19, 0))
    assert factors("BBB")[:"2024-01-31"].eq(2.0).all()
    assert s["integrity_findings"] == 1 and "ZeroDivisionError" in findings().at[0, "issue"]


def test_healthcheck_reports_findings(data_dir, monkeypatch):
    factory.build_db()
    Store().write("RELIANCE", Store().read("AAA"))
    monkeypatch.setattr(healthcheck, "datetime", frozen_datetime(ist(2024, 2, 10, 12, 0)))
    integrity.save_findings(pd.DataFrame(columns=integrity.FINDING_COLUMNS))
    assert healthcheck.collect()["ok"]
    integrity.save_findings(integrity.problem_row("x"))
    info = healthcheck.collect()
    assert not info["ok"] and "integrity_review.csv" in info["problems"][0]
