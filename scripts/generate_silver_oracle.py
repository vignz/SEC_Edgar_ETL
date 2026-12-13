"""Generate the frozen silver oracle fixtures (optimization plan 0.6).

Runs the CURRENT ``fundamentals_etl.silver_facts`` kernels over hand-crafted
edge cases plus seeded-random property cases and freezes their outputs to
``tests/fixtures/oracle/silver_cases.json``. Phase 3's native Spark rewrite must
reproduce these rows exactly; ``tests/test_silver_oracle.py`` also guards against
accidental drift in the Python kernels themselves.

Deterministic: fixed RNG seed, no network, no Spark. Re-run with:
    .venv/Scripts/python.exe scripts/generate_silver_oracle.py
"""

from __future__ import annotations

import json
import random
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fundamentals_etl import silver_facts as sf  # noqa: E402
from tests.parity_utils import normalize_row, sort_rows  # noqa: E402

OUT = ROOT / "tests" / "fixtures" / "oracle" / "silver_cases.json"
SEED = 20261213

HIST_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type", "accn", "source"]
CUR_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type"]
IDX_KEYS = ["cik", "period_end", "period_type"]


def cf(tag="Revenues", start=date(2025, 1, 1), end=date(2025, 12, 31), val=100.0,
       filed=date(2026, 2, 1), accn="a1", form="10-K", unit="USD", cik=1,
       taxonomy="us-gaap", fy=None, fp="FY", manifest_id="m1"):
    return {"cik": cik, "taxonomy": taxonomy, "tag": tag, "unit": unit,
            "start_date": start, "end_date": end, "val": val, "accn": accn,
            "form": form, "filed": filed, "fy": fy if fy is not None else end.year,
            "fp": fp, "manifest_id": manifest_id}


def sub(adsh="a1", cik=1, form="10-K", filed=date(2026, 2, 1), fy=2025, fp="FY",
        manifest_id="m1"):
    return {"adsh": adsh, "cik": cik, "form": form, "filed": filed, "fy": fy,
            "fp": fp, "manifest_id": manifest_id}


def num(adsh="a1", tag="Revenues", version="us-gaap/2025", ddate=date(2025, 12, 31),
        qtrs=4, uom="USD", segments="", coreg="", value=100.0, manifest_id="m1"):
    return {"adsh": adsh, "tag": tag, "version": version, "ddate": ddate, "qtrs": qtrs,
            "uom": uom, "segments": segments, "coreg": coreg, "value": value,
            "manifest_id": manifest_id}


def run_case(cf_rows=(), num_rows=(), sub_rows=(), min_end_date=None):
    facts = list(sf.facts_from_companyfacts(cf_rows, min_end_date=min_end_date))
    facts.extend(sf.facts_from_fsds(num_rows, sub_rows, min_end_date=min_end_date))
    hist = sf.build_fact_history(facts)
    cur = sf.build_fact_current(hist)
    idx = sf.build_period_index(hist)
    return {
        "fact_history": sort_rows(hist, HIST_KEYS),
        "fact_current": sort_rows(cur, CUR_KEYS),
        "period_index": sort_rows(idx, IDX_KEYS),
    }


def case(name, cf_rows=(), num_rows=(), sub_rows=(), min_end_date=None):
    return {
        "name": name,
        "min_end_date": min_end_date.isoformat() if min_end_date else None,
        "cf_rows": [normalize_row(r) for r in cf_rows],
        "num_rows": [normalize_row(r) for r in num_rows],
        "sub_rows": [normalize_row(r) for r in sub_rows],
        "expected": run_case(cf_rows, num_rows, sub_rows, min_end_date),
    }


def hand_cases():
    c = []
    c.append(case("annual_basic", [cf()]))
    c.append(case("week52", [cf(start=date(2025, 9, 4), end=date(2026, 9, 3))]))  # 364
    c.append(case("week53", [cf(start=date(2024, 9, 1), end=date(2025, 9, 1))]))  # 365->use 371 below
    c.append(case("week53_371", [cf(start=date(2024, 8, 26), end=date(2025, 9, 1))]))  # 371
    c.append(case("quarter_basic", [cf(start=date(2026, 1, 1), end=date(2026, 4, 1), form="10-Q", fp="Q1")]))
    c.append(case("quarter_extended_16wk", [cf(start=date(2026, 1, 1), end=date(2026, 4, 23), form="10-Q", fp="Q4")]))  # 112
    c.append(case("ytd_181", [cf(start=date(2026, 1, 1), end=date(2026, 7, 1), form="10-Q", fp="Q2")]))
    c.append(case("other_gap_140", [cf(start=date(2026, 1, 1), end=date(2026, 5, 21), form="10-Q", fp="Q2")]))  # 140 -> other
    c.append(case("instant_null_start", [cf(start=None, end=date(2026, 6, 30), form="10-Q", fp="Q2")]))
    c.append(case("fpi_20f", [cf(form="20-F")]))
    c.append(case("fpi_40f", [cf(form="40-F")]))
    c.append(case("amendment_10ka", [cf(form="10-K/A", accn="a2", filed=date(2026, 3, 1), val=100.2)]))
    c.append(case("superseded_latest", [
        cf(val=100.0, filed=date(2026, 2, 1), accn="a1"),
        cf(val=100.2, filed=date(2026, 3, 1), accn="a2")]))
    c.append(case("ambiguous_conflict", [
        cf(val=100.0, filed=date(2026, 2, 1), accn="a1"),
        cf(val=101.0, filed=date(2026, 3, 1), accn="a2")]))
    c.append(case("within_tolerance", [
        cf(val=100.0, filed=date(2026, 2, 1), accn="a1"),
        cf(val=100.2, filed=date(2026, 3, 1), accn="a2")]))
    c.append(case("tolerance_boundary_exact", [
        cf(val=100.5, filed=date(2026, 2, 1), accn="a1"),
        cf(val=100.0, filed=date(2026, 3, 1), accn="a2")]))  # diff 0.5 == tol -> NOT ambiguous
    c.append(case("tolerance_boundary_above", [
        cf(val=100.51, filed=date(2026, 2, 1), accn="a1"),
        cf(val=100.0, filed=date(2026, 3, 1), accn="a2")]))  # diff 0.51 > tol -> ambiguous
    c.append(case("small_value_ambiguous", [
        cf(val=0.006, filed=date(2026, 2, 1), accn="a1"),
        cf(val=0.0, filed=date(2026, 3, 1), accn="a2")]))  # tol 0.005*max(1,0)=0.005
    c.append(case("small_value_within", [
        cf(val=0.004, filed=date(2026, 2, 1), accn="a1"),
        cf(val=0.0, filed=date(2026, 3, 1), accn="a2")]))
    c.append(case("null_filed_accn_ordering", [
        cf(val=1.0, filed=None, accn=None),
        cf(val=2.0, filed=date(2026, 2, 1), accn="a1")]))
    # Identical (start,end,filed,accn) across sources: Python stable sort keeps
    # companyfacts before fsds; fsds is "latest". Phase 3 must replicate via source_rank.
    # True tie: cf start == fsds qtrs*91 start (2025-12-31 - 364 = 2025-01-02),
    # same end/filed/accn/tag/unit/taxonomy/period_type. Stable sort keeps cf
    # first; fsds is "latest". Phase 3 must replicate via source_rank.
    c.append(case("source_tiebreak_cf_before_fsds",
                  cf_rows=[cf(start=date(2025, 1, 2), end=date(2025, 12, 31),
                              val=100.0, accn="x1", filed=date(2026, 2, 1))],
                  num_rows=[num(adsh="x1", ddate=date(2025, 12, 31), qtrs=4, value=100.0)],
                  sub_rows=[sub(adsh="x1", filed=date(2026, 2, 1))]))
    # cf/fsds disagree on start by a day, same end -> grouped by end+period_type.
    c.append(case("cf_fsds_start_disagree",
                  cf_rows=[cf(start=date(2025, 1, 1), end=date(2025, 12, 31), val=100.0, accn="cf1", filed=date(2026, 2, 5))],
                  num_rows=[num(adsh="fs1", ddate=date(2025, 12, 31), qtrs=4, value=100.0)],
                  sub_rows=[sub(adsh="fs1", filed=date(2026, 2, 4))]))
    c.append(case("fp_empty_default", [cf(fp="")]))
    c.append(case("fp_empty_quarter", [cf(start=date(2026, 1, 1), end=date(2026, 4, 1), form="10-Q", fp="")]))
    c.append(case("fsds_taxonomy_rules",
                  num_rows=[num(adsh="t1", tag="A", version="us-gaap/2025", value=1.0),
                            num(adsh="t1", tag="B", version="t1", value=2.0),
                            num(adsh="t1", tag="C", version="", value=3.0),
                            num(adsh="t1", tag="D", version="rxp", value=4.0)],
                  sub_rows=[sub(adsh="t1")]))
    c.append(case("fsds_segments_coreg_excluded",
                  num_rows=[num(adsh="s1", value=1.0, segments=""),
                            num(adsh="s1", tag="X", value=2.0, segments="Segment=Cloud;"),
                            num(adsh="s1", tag="Y", value=3.0, coreg="CoReg")],
                  sub_rows=[sub(adsh="s1")]))
    c.append(case("fsds_qtrs0_instant",
                  num_rows=[num(adsh="q0", ddate=date(2025, 12, 31), qtrs=0, value=50.0)],
                  sub_rows=[sub(adsh="q0")]))
    c.append(case("fsds_qtrs4_start_approx",
                  num_rows=[num(adsh="q4", ddate=date(2025, 12, 31), qtrs=4, value=100.0)],
                  sub_rows=[sub(adsh="q4")]))
    c.append(case("cutoff_filter", [cf(end=date(2020, 12, 31)), cf(end=date(2025, 12, 31))],
                  min_end_date=date(2023, 1, 1)))
    c.append(case("period_index_keep_types", [
        cf(start=None, end=date(2026, 6, 30), form="10-Q"),                      # instant -> excluded
        cf(start=date(2026, 1, 1), end=date(2026, 5, 21), form="10-Q"),          # other -> excluded
        cf(start=date(2026, 1, 1), end=date(2026, 4, 1), form="10-Q", fp="Q1")]))  # quarter -> kept
    c.append(case("multi_tag_unit_groups", [
        cf(tag="Revenues", unit="USD", val=100.0),
        cf(tag="Assets", unit="USD", val=500.0),
        cf(tag="Revenues", unit="shares", val=10.0)]))
    return c


def random_cases(n=25):
    rng = random.Random(SEED)
    tags = ["Revenues", "Assets", "NetIncomeLoss", "CustomTag"]
    units = ["USD", "shares", "pure"]
    durations = [(365, "10-K", "FY"), (364, "10-K", "FY"), (371, "10-K", "FY"),
                 (90, "10-Q", "Q1"), (112, "10-Q", "Q4"), (181, "10-Q", "Q2"),
                 (140, "10-Q", "Q2")]
    cases = []
    for i in range(n):
        cik = rng.choice([1, 2])
        end = date(2025, 12, 31) - timedelta(days=rng.choice([0, 365, 730]))
        cf_rows, num_rows, sub_rows = [], [], []
        for t in rng.sample(tags, rng.randint(1, 3)):
            dur, form, fp = rng.choice(durations)
            start = end - timedelta(days=dur)
            unit = rng.choice(units)
            base = round(rng.uniform(1, 1000), 2)
            versions = rng.randint(1, 3)
            for v in range(versions):
                filed = date(2026, 2, 1) + timedelta(days=v * 30 + rng.randint(0, 5))
                accn = f"{t[:3]}{v}"
                val = base + (rng.choice([0, 0, 0.1, 0.6, 2.0]) * (1 if v else 0))
                src = rng.choice(["cf", "fsds", "both"])
                fkw = dict(tag=t, start=start, end=end, val=val, filed=filed,
                           accn=accn, form=form, unit=unit, cik=cik, fp=fp)
                if rng.random() < 0.15:
                    fkw["filed"] = None
                if rng.random() < 0.1:
                    fkw["accn"] = None
                if src in ("cf", "both"):
                    cf_rows.append(cf(**fkw))
                if src in ("fsds", "both"):
                    adsh = accn or f"acc{v}"
                    qtrs = 4 if form == "10-K" else (0 if dur == 0 else rng.choice([1, 2, 4]))
                    num_rows.append(num(adsh=adsh, tag=t, version="us-gaap/2025",
                                        ddate=end, qtrs=qtrs, uom=unit, value=val))
                    sub_rows.append(sub(adsh=adsh, cik=cik, form=form, filed=filed, fp=fp))
        cases.append(case(f"random_{i:02d}", cf_rows, num_rows, sub_rows))
    return cases


def classify_boundaries():
    specs = [
        (date(2025, 9, 1), date(2026, 9, 1), "10-K"),    # 365 annual
        (date(2025, 9, 4), date(2026, 9, 3), "10-K"),    # 364 annual
        (date(2024, 8, 26), date(2025, 9, 1), "10-K"),   # 371 annual
        (date(2026, 1, 1), date(2026, 4, 1), "10-Q"),    # 90 quarter
        (date(2026, 1, 1), date(2026, 4, 23), "10-Q"),   # 112 quarter_extended
        (date(2026, 1, 1), date(2026, 7, 1), "10-Q"),    # 181 ytd
        (date(2026, 1, 1), date(2026, 5, 21), "10-Q"),   # 140 other (gap)
        (date(2026, 1, 1), date(2026, 5, 11), "10-Q"),   # 130 quarter_extended boundary
        (date(2026, 1, 1), date(2026, 5, 12), "10-Q"),   # 131 other (gap start)
        (None, date(2026, 6, 30), "10-Q"),               # instant
        (date(2025, 1, 1), date(2025, 12, 31), "20-F"),  # annual FPI
        (date(2025, 1, 1), date(2025, 12, 31), "40-F"),  # annual FPI
        (date(2025, 1, 1), date(2025, 12, 31), "10-K/A"),  # annual amendment
        (date(2025, 1, 1), date(2025, 12, 31), "8-K"),   # other form
    ]
    out = []
    for start, end, form in specs:
        ptype, dur = sf.classify_period(start, end, form)
        out.append({"start": start.isoformat() if start else None,
                    "end": end.isoformat(), "form": form,
                    "expected": [ptype, dur]})
    return out


def main():
    cases = hand_cases() + random_cases()
    payload = {
        "version": 1,
        "seed": SEED,
        "source": "fundamentals_etl.silver_facts (frozen reference behavior)",
        "classify_boundaries": classify_boundaries(),
        "cases": cases,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {OUT} ({len(cases)} cases, {len(payload['classify_boundaries'])} boundaries)")


if __name__ == "__main__":
    main()
