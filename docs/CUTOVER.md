# P12 — Parity, Shadow, and Cutover

## Modes

`FUNDAMENTALS_SOURCE` controls the read policy:

| Value | Behavior |
|---|---|
| `live` | Always use the live extractor. Rollback mode. |
| `precomputed` | Read MotherDuck; fall back to live on a miss. Default after cutover. |
| `shadow` | Serve precomputed, run live for comparison, emit a diff report. |

```python
from fundamentals_etl.parity import resolve_document

doc = resolve_document(
    "MU",
    precomputed=lambda t: reader.get(t),
    live=lambda t: live_extractor(t),
    on_shadow=lambda t, report: write_report(report, Path(f"data/shadow/{t}.json")),
)
```

## Preconditions

1. `FUNDAMENTALS_SOURCE=live` is the current production behavior and is tested.
2. T1 golden-master exact test passes.
3. T2 corpus diff has zero **unexplained** differences.
4. MotherDuck reader latency and memory have been measured.
5. `databricks.yml` nightly job completes without failures.

## T2 corpus diff

```powershell
# Export the precomputed side from MotherDuck and diff it:
uv run python scripts/validate_docs.py `
  --database md:sec_serving `
  --expected data/golden_docs `
  --actual-out data/precomputed_docs `
  --out data/parity_report.json

# Or diff two already-exported directories:
uv run python -m fundamentals_etl.jobs.databricks_parity `
  --expected data/golden_docs `
  --actual data/precomputed_docs `
  --out data/parity_report.json
```

- Exit code 0 requires zero unexplained differences and no missing tickers.
- `--allowlist` accepts comma-separated regexes for declared v2 changes, e.g.
  `^\$\.periods\.annual\.filed_dates,^\$\.modules\[2\]\.institutional`.
- Any allowlisted path is reported under `declared`, not hidden.
- Floats are exact by default. `--tolerance 0` is the v1 contract.

## Shadow run

1. Deploy with `FUNDAMENTALS_SOURCE=shadow`.
2. Keep the live extractor available.
3. For each analyzed ticker, write the shadow report to `data/shadow/`.
4. Run for at least two weeks across the serving universe.
5. Triage every unexplained diff:
   - statement/ratio drift → fix the ETL
   - peer set change → update `peer_set_version` and allowlist if intentional
   - 13F census change → schema v2 decision
6. Re-run the corpus diff after each fix.

## Cutover

1. Final shadow report: zero unexplained diffs.
2. Set `FUNDAMENTALS_SOURCE=precomputed`.
3. Restart the agent service; clear the reader LRU if the process is long-lived.
4. Monitor:
   - read p50/p95
   - fallback rate (`not_found` / stale)
   - doc `content_hash` changes
   - MotherDuck CU and size
   - nightly `ops.run_log` failures
5. Keep `live` available for at least one release cycle.

## Rollback

Set:

```text
FUNDAMENTALS_SOURCE=live
```

Restart the service. No data migration is required: the live path is unchanged.

## Acceptance

- T1: exact golden document.
- T2: zero unexplained diffs on the frozen corpus.
- T3: two-week shadow with zero unexplained diffs.
- Rollback tested by flipping `FUNDAMENTALS_SOURCE` and confirming live output.
- Serving latency/size/RSS within budget.