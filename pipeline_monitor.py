"""A small, offline-first pipeline run ledger and reliability monitor."""
import argparse
from contextlib import closing
import csv
from datetime import datetime, timezone
import io
import json
import sqlite3
import sys


SCHEMA = """
CREATE TABLE IF NOT EXISTS attempts (
    pipeline TEXT NOT NULL, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    started_at TEXT NOT NULL, finished_at TEXT, status TEXT NOT NULL,
    sla_seconds INTEGER NOT NULL, detail TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (pipeline, run_id, attempt),
    CHECK (attempt >= 1), CHECK (sla_seconds > 0),
    CHECK (status IN ('RUNNING','SUCCEEDED','FAILED'))
);
"""


def timestamp(value=None):
    """Parse timezone-aware ISO 8601; normalize to UTC for comparisons."""
    dt = datetime.now(timezone.utc) if value is None else datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.tzinfo is None:
        raise ValueError('timestamp requires a timezone offset (e.g. Z)')
    return dt.astimezone(timezone.utc).isoformat(timespec='microseconds')


def seconds(start, end):
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()


def connect(db):
    connection = sqlite3.connect(db, timeout=10)
    connection.row_factory = sqlite3.Row
    connection.executescript(SCHEMA)
    return connection


def start_run(db, pipeline, run_id, attempt, sla_seconds, at=None):
    if not pipeline.strip() or not run_id.strip():
        raise ValueError('pipeline and run ID must be nonempty')
    if attempt < 1 or sla_seconds < 1:
        raise ValueError('attempt and SLA seconds must be positive')
    at = timestamp(at)
    with closing(connect(db)) as conn, conn:
        conn.execute('BEGIN IMMEDIATE')
        previous = conn.execute('SELECT * FROM attempts WHERE pipeline=? AND run_id=? ORDER BY attempt DESC LIMIT 1', (pipeline, run_id)).fetchone()
        if previous is None:
            if attempt != 1:
                raise ValueError('first attempt must be 1')
        else:
            if attempt != previous['attempt'] + 1 or previous['status'] != 'FAILED':
                raise ValueError('retry must be the next attempt after a failed attempt')
            if at < previous['finished_at']:
                raise ValueError('retry cannot start before prior attempt finished')
            if sla_seconds != previous['sla_seconds']:
                raise ValueError('SLA must remain unchanged across retries')
        conn.execute('INSERT INTO attempts (pipeline, run_id, attempt, started_at, status, sla_seconds) VALUES (?,?,?,?,?,?)', (pipeline, run_id, attempt, at, 'RUNNING', sla_seconds))


def finish_run(db, pipeline, run_id, attempt, status, detail='', at=None):
    if status not in ('SUCCEEDED', 'FAILED'):
        raise ValueError('finish status must be SUCCEEDED or FAILED')
    at = timestamp(at)
    with closing(connect(db)) as conn, conn:
        conn.execute('BEGIN IMMEDIATE')
        row = conn.execute('SELECT * FROM attempts WHERE pipeline=? AND run_id=? AND attempt=?', (pipeline, run_id, attempt)).fetchone()
        if row is None or row['status'] != 'RUNNING':
            raise ValueError('attempt must exist and be running')
        if at < row['started_at']:
            raise ValueError('finish cannot precede start')
        conn.execute('UPDATE attempts SET finished_at=?, status=?, detail=? WHERE pipeline=? AND run_id=? AND attempt=?', (at, status, detail, pipeline, run_id, attempt))


def _totals(entries, include_stale=False):
    totals = {status.lower(): sum(e['status'] == status for e in entries) for status in ('RUNNING', 'SUCCEEDED', 'FAILED')}
    totals.update(runs=len(entries), retries=sum(e['attempts'] - 1 for e in entries),
                  sla_breaches=sum(e['sla_breached'] for e in entries))
    if include_stale:
        totals['stale'] = sum(e['stale'] for e in entries)
    return totals


def _by_pipeline(entries, include_stale=False):
    """Summarize the same point-in-time logical runs, not individual attempts."""
    grouped = {}
    for entry in entries:
        grouped.setdefault(entry['pipeline'], []).append(entry)
    result = {}
    for name, runs in sorted(grouped.items()):
        counts = _totals(runs, include_stale)
        terminal = counts['succeeded'] + counts['failed']
        counts.update(success_rate=counts['succeeded'] / terminal if terminal else None,
                      failure_rate=counts['failed'] / terminal if terminal else None)
        result[name] = counts
    return result


def report(db, at=None, pipeline=None, stale_after=None, by_pipeline=False):
    """SLA is end-to-end elapsed wall time, including all retries."""
    if stale_after is not None and stale_after <= 0:
        raise ValueError('stale threshold must be positive')
    at = timestamp(at)
    with closing(connect(db)) as conn:
        if pipeline is None:
            rows = conn.execute('SELECT * FROM attempts ORDER BY pipeline, run_id, attempt').fetchall()
        else:
            rows = conn.execute('SELECT * FROM attempts WHERE pipeline=? ORDER BY pipeline, run_id, attempt', (pipeline,)).fetchall()
    grouped = {}
    for row in rows:
        # Historical snapshots include only events that occurred by the given time.
        if row['started_at'] > at:
            continue
        grouped.setdefault((row['pipeline'], row['run_id']), []).append(dict(row))
    entries = []
    for (pipeline, run_id), attempts in grouped.items():
        latest = attempts[-1]
        finished = latest['finished_at'] is not None and latest['finished_at'] <= at
        status = latest['status'] if finished else 'RUNNING'
        elapsed = seconds(attempts[0]['started_at'], latest['finished_at'] if finished else at)
        sla = latest['sla_seconds']
        entries.append({'pipeline': pipeline, 'run_id': run_id, 'attempts': len(attempts), 'status': status, 'elapsed_seconds': round(elapsed, 3), 'sla_seconds': sla, 'sla_breached': elapsed > sla})
        if stale_after is not None:
            entries[-1]['stale'] = not finished and seconds(latest['started_at'], at) >= stale_after
    result = {'as_of': at, 'totals': _totals(entries, stale_after is not None), 'runs': entries}
    if by_pipeline:
        result['by_pipeline'] = _by_pipeline(entries, stale_after is not None)
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db', default='monitor.sqlite3', help='SQLite ledger path')
    subs = p.add_subparsers(dest='command', required=True)
    for cmd in ('start', 'finish'):
        sub = subs.add_parser(cmd)
        sub.add_argument('--pipeline', required=True)
        sub.add_argument('--run-id', required=True)
        sub.add_argument('--attempt', type=int, default=1)
        sub.add_argument('--at', help='ISO timestamp with timezone; defaults to now')
        if cmd == 'start':
            sub.add_argument('--sla-seconds', type=int, required=True)
        else:
            sub.add_argument('--status', choices=['SUCCEEDED', 'FAILED'], required=True)
            sub.add_argument('--detail', default='', help='optional non-secret diagnostic text')
    summary = subs.add_parser('summary')
    summary.add_argument('--pipeline', help='filter summary to an exact pipeline name')
    summary.add_argument('--at')
    summary.add_argument('--by-pipeline', action='store_true',
                         help='include per-pipeline counts and terminal rates (text/JSON only)')
    summary.add_argument('--stale-after', type=int, metavar='SECONDS',
                         help='flag running attempts at least this many seconds old')
    output = summary.add_mutually_exclusive_group()
    output.add_argument('--json', action='store_true')
    output.add_argument('--csv', action='store_true', help='write one CSV row per logical run')
    summary.add_argument('--fail-on-alert', action='store_true', help='exit 2 for failed runs, breached SLAs or flagged stale attempts')
    return p


def main(argv=None):
    p = parser()
    args = p.parse_args(argv)
    if args.command == 'summary' and args.by_pipeline and args.csv:
        p.error('--by-pipeline is not supported with --csv; use text or --json')
    try:
        if args.command == 'start':
            start_run(args.db, args.pipeline, args.run_id, args.attempt, args.sla_seconds, args.at)
            print('Attempt started.')
        elif args.command == 'finish':
            finish_run(args.db, args.pipeline, args.run_id, args.attempt, args.status, args.detail, args.at)
            print(f'Attempt finished: {args.status}')
        else:
            result = report(args.db, args.at, args.pipeline, args.stale_after, by_pipeline=args.by_pipeline)
            if args.json:
                print(json.dumps(result, indent=2, ensure_ascii=False))
            elif args.csv:
                # Let the CSV writer handle newlines, including newlines inside IDs.
                if sys.platform == 'win32' and isinstance(sys.stdout, io.TextIOWrapper):
                    sys.stdout.reconfigure(newline='')
                fields = (
                    'pipeline', 'run_id', 'attempts', 'status', 'elapsed_seconds', 'sla_seconds', 'sla_breached',
                )
                if args.stale_after is not None:
                    fields += ('stale',)
                writer = csv.DictWriter(sys.stdout, fieldnames=fields, extrasaction='ignore')
                writer.writeheader()
                writer.writerows(result['runs'])
            else:
                print(' | '.join(f'{key}={value}' for key, value in result['totals'].items()))
                for run in result['runs']:
                    # repr keeps control characters from being rendered in a terminal.
                    print(f"{run['pipeline']!r}/{run['run_id']!r}: {run['status']} ({run['attempts']} attempts; {run['elapsed_seconds']}s/{run['sla_seconds']}s SLA)" + (' [SLA BREACH]' if run['sla_breached'] else '')
                          + (' [STALE]' if run.get('stale') else ''))
                for name, counts in result.get('by_pipeline', {}).items():
                    parts = []
                    for key, value in counts.items():
                        if key in ('success_rate', 'failure_rate'):
                            parts.append(f'{key}=' + (f'{value:.1%}' if value is not None else 'n/a'))
                        else:
                            parts.append(f'{key}={value}')
                    print(f'Pipeline {name!r}: ' + ' | '.join(parts))
            if args.fail_on_alert and (result['totals']['failed'] or result['totals']['sla_breaches']
                                       or result['totals'].get('stale')):
                return 2
        return 0
    except (ValueError, sqlite3.Error, OSError, OverflowError) as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
