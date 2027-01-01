# Pipeline Reliability Monitor

A lightweight, dependency-free data engineering tool that records pipeline attempts, tracks retries, and checks end-to-end service-level objectives. Runs locally with Python 3.10+ and SQLite; no cloud account, data platform, or credentials required.

## What it demonstrates

- Persistent, auditable attempt history and validated state transitions (`RUNNING` → `SUCCEEDED` or `FAILED`).
- A failed attempt may be retried only with the next attempt number. Successful runs are terminal.
- SLA checks use elapsed wall-clock time across an entire logical run, including time spent waiting between retries.
- Machine-readable JSON for another monitoring tool, a concise terminal report for engineers, and an alert exit code suitable for automation.

```mermaid
flowchart LR
    A[Pipeline tasks] -->|start / finish CLI| B[State validation]
    B -->|Atomic write| C[(SQLite attempt ledger)]
    C --> D[Latest-state and SLA summary]
    D --> E[Human-readable status]
    D --> F[JSON metrics / alert exit code]
```

## Quickstart

From the repository root, with Python 3.10 or later:

```sh
python pipeline_monitor.py --db demo.sqlite3 start --pipeline orders --run-id demo-001 --sla-seconds 60 --at 2026-12-01T00:00:00Z
python pipeline_monitor.py --db demo.sqlite3 finish --pipeline orders --run-id demo-001 --status FAILED --at 2026-12-01T00:00:20Z --detail 'Synthetic timeout'
python pipeline_monitor.py --db demo.sqlite3 start --pipeline orders --run-id demo-001 --attempt 2 --sla-seconds 60 --at 2026-12-01T00:00:30Z
python pipeline_monitor.py --db demo.sqlite3 finish --pipeline orders --run-id demo-001 --attempt 2 --status SUCCEEDED --at 2026-12-01T00:01:10Z
python pipeline_monitor.py --db demo.sqlite3 summary --at 2026-12-01T00:02:00Z
```

Expected final output from this **synthetic scenario**:

```text
running=0 | succeeded=1 | failed=0 | runs=1 | retries=1 | sla_breaches=1
'orders'/'demo-001': SUCCEEDED (2 attempts; 70.0s/60s SLA) [SLA BREACH]
```

The logical run succeeded, but its 60-second target was exceeded after a retry. The database is created automatically. Use a new database path or run ID for another demo. Without `--at`, the CLI uses current UTC time. All explicit timestamps require a timezone offset. The SLA metric is breached strictly when elapsed time exceeds the threshold; equal elapsed and SLA is not a breach.

To integrate with a shell check:

```sh
python pipeline_monitor.py --db demo.sqlite3 summary --at 2026-12-01T00:02:00Z --json --fail-on-alert
```

Exit codes: `0` success, `1` input/database error, `2` alert when `--fail-on-alert` sees a failed latest attempt or SLA breach. Argument parser errors also use `2`; distinguish them by stderr. Historical summaries disregard future starts and finishes.

For a CSV export, use `summary --csv` instead of `--json`:

```sh
python pipeline_monitor.py --db demo.sqlite3 summary --csv --pipeline orders --at 2026-12-01T00:02:00Z > runs.csv
```

The columns are `pipeline,run_id,attempts,status,elapsed_seconds,sla_seconds,sla_breached`.
With `--stale-after`, the CSV appends an eighth column, `stale` (`True` or `False`).
There is one row per logical run (including its retries), or just the header if none match.
Attempt details are not exported. IDs are preserved as text; when using a spreadsheet,
import the identifier columns as text rather than formulas. The filters and alert exit codes
are the same as for the other reports.

### Reliability by pipeline

Add `--by-pipeline` to a terminal or JSON summary to see counts and reliability
for each pipeline, without changing the overall totals or per-run entries:

```sh
python pipeline_monitor.py --db demo.sqlite3 summary --at 2026-12-01T00:02:00Z --by-pipeline --json
```

JSON includes a `by_pipeline` object keyed by exact pipeline name. Each group
uses the same `runs` (total), `running`, `succeeded`, `failed`, `retries` and
`sla_breaches` counts as the overall totals, calculated only from logical runs
visible at the selected time. A successful retry is one succeeded run, not
a separate failed run. `success_rate` and `failure_rate` are fractions from 0 to 1
using only succeeded + failed runs as the denominator. Running-only groups
have `null` rates; in the terminal report, rates are percentages or `n/a`.
For the synthetic demo, orders has one succeeded run, one retry, one SLA
breach, success rate 1 and failure rate 0. Combining with `--pipeline` limits
the breakdown to the selected pipeline; an empty selection has an empty
`by_pipeline` object. If `--stale-after` is set, each group also has a `stale` count.

The existing per-run CSV schema is unchanged: use `--by-pipeline` with the
terminal report or `--json`, not `--csv` (that combination is a parser error).
Alert exit codes are still calculated from the same overall summary.

## Development

```sh
python -m unittest discover -s tests -v
```

GitHub Actions runs this test suite for supported Python versions. Duplicate submissions are rejected rather than silently rewriting history. Use unique run IDs in production integrations and handle CLI errors. Never put tokens, credentials, personal data or client data into run details; the database is locally persisted and not encrypted by this tool.

## Scope and roadmap

This is an original portfolio/reference implementation, not a production observability platform. It provides local run persistence and point-in-time status, but not distributed collectors, authentication, dashboards, alert delivery, or automatic retries. Azure Data Factory, Fabric and Airflow could call the CLI from a suitable agent or adapter; those integrations are not implemented or tested here.

Useful contributions include richer aggregations, read-only exports, and documented adapters with synthetic fixtures. See [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) and [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE).

### Stale running attempts

Use `summary --stale-after 900` to flag attempts still running at least 900
seconds after their start at the selected `--at` time. A retry starts a new
age clock. The SLA still includes earlier attempts. The threshold must be
positive and adds a per-run `stale` flag and a `totals.stale` count without
updating any attempts. Combine with `--fail-on-alert` to exit 2 on stale
attempts as well as failures and SLA breaches. Omit the threshold to keep
the original report and alert behavior.
