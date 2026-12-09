import csv
import json
from datetime import date

from seeds.seed_ref import seed


def _read(path):
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def test_seed_ref_counts(tmp_path):
    counts = seed(tmp_path, "v1", date(2026, 12, 8))
    assert counts["tag_chain.csv"] > 0
    assert counts["statement_field.csv"] == 73
    # bank has two SIC ranges (6000-6199 and 6712); one row per range.
    assert counts["sector_profile.csv"] == 8
    assert counts["peer_map.csv"] == 15

    tags = _read(tmp_path / "tag_chain.csv")
    fields = _read(tmp_path / "statement_field.csv")
    sectors = _read(tmp_path / "sector_profile.csv")
    peers = _read(tmp_path / "peer_map.csv")

    # 74 concepts in TAG_CHAINS; 3 are extension points with empty chains
    # (segment_revenue, segment_operating_income, market_cap).
    assert len({r["metric"] for r in tags}) == 71
    assert {"revenue", "total_assets", "operating_income"}.issubset(
        {r["metric"] for r in tags}
    )
    # net_debt/total_debt are DERIVERS outputs, not raw tag-chain concepts.
    assert "net_debt" not in {r["metric"] for r in tags}
    assert {"revenue", "operating_income"}.issubset({r["concept"] for r in fields})
    assert {"bank", "reit", "insurance"}.issubset({r["profile_key"] for r in sectors})
    assert len({r["profile_key"] for r in sectors}) == 7
    assert {r["ticker"] for r in peers} == {"URG", "NVO", "SOUN"}

    # JSON list columns must be valid JSON.
    assert json.loads(fields[0]["label_terms"]) is not None
    assert json.loads(sectors[0]["ratio_suppress"]) is not None