# Pipeline Reliability Monitor: first-time guide

[Project overview](README.md) · [Contributing](CONTRIBUTING.md)

## What this tool includes

A local Python and SQLite command-line monitor for data pipeline attempt history. It demonstrates validated run-state transitions, retries, service-level agreement (SLA) tracking, point-in-time reports, exact pipeline-name filtering, JSON output, and an alert exit code suitable for a command runner.

| Topic | What you will see |
| --- | --- |
| Run identity | Pipeline name plus logical run ID and attempt number |
| State transitions | Start RUNNING, then finish SUCCEEDED or FAILED |
| Retries | Failed attempts can be retried sequentially; successful runs are terminal |
| SLA | Duration from first logical start to finish, including retry waiting time |
| Monitoring | Current and historical summaries, exact filters, JSON/alerts |

Requires Python 3.10+ and Git (or download a ZIP). No dependencies, cloud services, credentials or external data.

## 1. Open the project

```sh
git clone https://github.com/Vikram-Pagadala/pipeline-reliability-monitor.git
cd pipeline-reliability-monitor
python --version
python pipeline_monitor.py --help
```

If needed, substitute `python3`. Use a fresh local database path and unique run ID each time to avoid duplicate attempt errors.

## 2. Create a sample failed attempt, retry, and finish

The timestamps below are explicit UTC sample times, so the result is reproducible.

```sh
python pipeline_monitor.py --db trial.sqlite3 start --pipeline orders --run-id practice-001 --sla-seconds 60 --at 2026-12-01T00:00:00Z
python pipeline_monitor.py --db trial.sqlite3 finish --pipeline orders --run-id practice-001 --status FAILED --at 2026-12-01T00:00:20Z --detail 'Sample timeout'
python pipeline_monitor.py --db trial.sqlite3 start --pipeline orders --run-id practice-001 --attempt 2 --sla-seconds 60 --at 2026-12-01T00:00:30Z
python pipeline_monitor.py --db trial.sqlite3 finish --pipeline orders --run-id practice-001 --attempt 2 --status SUCCEEDED --at 2026-12-01T00:01:10Z
```

Expected responses: Attempt started; Attempt finished: FAILED; Attempt started; Attempt finished: SUCCEEDED.

The labels and the failure detail here are intentionally sample records. Never place customer data, credentials or client information in the locally stored detail text.

## 3. Read the exact pipeline summary and history

```sh
python pipeline_monitor.py --db trial.sqlite3 summary --pipeline orders --at 2026-12-01T00:02:00Z
```

Expected:

```text
running=0 | succeeded=1 | failed=0 | runs=1 | retries=1 | sla_breaches=1
'orders'/'practice-001': SUCCEEDED (2 attempts; 70.0s/60s SLA) [SLA BREACH]
```

The logical run succeeded in 70 seconds, but exceeded its 60-second target. The 10-second gap between attempts counts toward the duration.

The `--pipeline` summary filter uses an exact pipeline name, including capitalization. Try:

```sh
python pipeline_monitor.py --db trial.sqlite3 summary --pipeline Orders --at 2026-12-01T00:02:00Z
python pipeline_monitor.py --db trial.sqlite3 summary --pipeline orders --at 2026-12-01T00:00:25Z
```

`Orders` matches no runs (zero totals). The historical summary at 00:00:25 shows one failed attempt, 20 seconds elapsed and no SLA breach at that point; the later retry is not visible yet. Omit `--pipeline` to summarize all pipelines. Omit `--at` for the current UTC time.

## 4. Understand alerts and JSON

```sh
python pipeline_monitor.py --db trial.sqlite3 summary --pipeline orders --at 2026-12-01T00:02:00Z --json --fail-on-alert
```

The JSON includes `as_of`, run totals, and individual run details: pipeline ID, attempt count, status, elapsed time, SLA limit and breach flag. For the sample case the exit code is 2, indicating an alert with `--fail-on-alert`. Code 0 means no alert/error; code 1 means input/database error. Parser errors also use code 2 and can be distinguished by stderr. The CLI reports the alert; it does not send notifications or perform automatic retries.

### Check exit codes in a shell

Run this whole block from the repository root in a POSIX shell. It creates a fresh temporary ledger with three fictional runs, then checks local status with explicit UTC timestamps.

```sh
(
    set -e
    tmp=$(mktemp -d) || exit 1
    trap 'rm -rf "$tmp"' 0
    db="$tmp/ledger.sqlite3"

    seed() {
        python pipeline_monitor.py --db "$db" start --pipeline "$1" --run-id demo --sla-seconds 60 --at 2026-12-01T00:00:00Z
        python pipeline_monitor.py --db "$db" finish --pipeline "$1" --run-id demo --status "$2" --at "$3"
    }
    seed healthy SUCCEEDED 2026-12-01T00:00:30Z
    seed failure FAILED 2026-12-01T00:00:20Z
    seed slow SUCCEEDED 2026-12-01T00:01:10Z

    check() {
        if python pipeline_monitor.py --db "$db" "$@" >"$tmp/report.json" 2>"$tmp/error.log"; then
            rc=0
        else
            rc=$?
        fi
        case "$rc" in
            0) echo '0: no alert' ;;
            1) echo '1: input or database error'; cat "$tmp/error.log" >&2 ;;
            2) if [ -s "$tmp/report.json" ] && [ ! -s "$tmp/error.log" ]; then
                   echo '2: failure or SLA alert'
               else
                   echo '2: usage or other error'; cat "$tmp/error.log" >&2
               fi ;;
            *) echo "Unexpected exit code: $rc" ;;
        esac
    }

    check summary --pipeline healthy --at 2026-12-01T00:02:00Z --json --fail-on-alert
    check summary --pipeline failure --at 2026-12-01T00:02:00Z --json --fail-on-alert
    check summary --pipeline slow --at 2026-12-01T00:02:00Z --json --fail-on-alert
    check summary --at 2026-12-01T00:02:00 --json --fail-on-alert
    check summary --not-an-option --json --fail-on-alert
)
```

After the setup messages, the checks print `0: no alert`, two `2: failure or SLA alert` lines, `1: input or database error`, and `2: usage or other error`, in that order. Error diagnostics remain on stderr. The example deliberately handles each result and continues; it does not send notifications or retry jobs. The stream check is specific to this CLI and does not validate the JSON report or return an aggregate exit status.

Exit 0 means no alert was found in the selected report, not that the expected pipeline ran. An unmatched pipeline filter or a wrong, writable database path (which can create an empty ledger) can also give exit 0. In your own integration, confirm the ledger path and expected run count before interpreting the report.

## 5. Explore and test the implementation

Open [pipeline_monitor.py](pipeline_monitor.py) to trace the start/finish state checks, SQLite writes, latest-state aggregation, historical time filtering and CLI output. Review [tests/test_monitor.py](tests/test_monitor.py) for failure/retry, SLA, validation, historical snapshots, and the exact pipeline-filter regression tests.

```sh
python -m unittest discover -s tests -v
```

Try an independent fresh run with a completion time of exactly 60 seconds, or add a separate pipeline name and compare filtered versus unfiltered summaries. A threshold equality is not a breach.

This is a local reference implementation. It is not a distributed observability platform, scheduler, cloud connector, alert-delivery product, or encrypted production audit log. A future adapter could call the commands from an orchestrator such as Azure Data Factory, Microsoft Fabric or Airflow, but those integrations are not implemented or tested.
