import csv
import json
import tempfile
import unittest
from pathlib import Path
from subprocess import run
import sys

import pipeline_monitor as pm


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = str(Path(self.tmp.name) / 'ledger.db')

    def start(self, attempt=1, at='2026-12-01T00:00:00Z', sla=60):
        pm.start_run(self.db, 'orders', 'daily', attempt, sla, at)

    def finish(self, attempt=1, status='FAILED', at='2026-12-01T00:00:20Z'):
        pm.finish_run(self.db, 'orders', 'daily', attempt, status, at=at)

    def test_stale_attempt_age_at_historical_boundary(self):
        self.start()
        self.finish()
        self.start(2, '2026-12-01T00:00:30Z')
        self.finish(2, 'SUCCEEDED', '2026-12-01T00:00:50Z')
        for second, stale in [(10, True), (20, False), (39, False), (40, True),
                              (41, True), (50, False)]:
            with self.subTest(second=second):
                at = f'2026-12-01T00:00:{second:02d}Z'
                result = pm.report(self.db, at, stale_after=10)
                self.assertIs(result['runs'][0]['stale'], stale)
                self.assertEqual(result['totals']['stale'], int(stale))
                self.assertEqual(result['totals']['sla_breaches'], 0)
        for threshold in (0, -1):
            with self.assertRaises(ValueError):
                pm.report(self.db, stale_after=threshold)

    def test_stale_alert_is_opt_in(self):
        self.start()
        args = [sys.executable, pm.__file__, '--db', self.db, 'summary',
                '--at', '2026-12-01T00:00:15Z']
        for output in ([], ['--json'], ['--csv']):
            for threshold in ([], ['--stale-after', '10']):
                for alert in ([], ['--fail-on-alert']):
                    with self.subTest(output=output, threshold=threshold, alert=alert):
                        result = run(args + output + threshold + alert, capture_output=True, text=True)
                        self.assertEqual(result.returncode, 2 if threshold and alert else 0, result.stderr)
                        if output == ['--csv']:
                            row, = csv.DictReader(result.stdout.splitlines())
                            self.assertEqual(len(row), 8 if threshold else 7)
                            self.assertEqual(row.get('stale'), 'True' if threshold else None)
                        elif output == ['--json']:
                            data = json.loads(result.stdout)
                            self.assertIs(data['runs'][0].get('stale'), True if threshold else None)
                            self.assertEqual(data['totals'].get('stale'), 1 if threshold else None)
                        else:
                            self.assertEqual('[STALE]' in result.stdout, bool(threshold))

    def test_failure_retry_end_to_end_sla(self):
        self.start()
        self.finish()
        self.start(2, '2026-12-01T00:00:30Z')
        self.finish(2, 'SUCCEEDED', '2026-12-01T00:01:10Z')
        result = pm.report(self.db, '2026-12-01T00:02:00Z')
        self.assertEqual(result['totals'], {'running': 0, 'succeeded': 1, 'failed': 0, 'runs': 1, 'retries': 1, 'sla_breaches': 1})
        self.assertEqual(result['runs'][0]['elapsed_seconds'], 70)

    def test_invalid_transitions_and_timestamp(self):
        with self.assertRaises(ValueError): self.start(attempt=2)
        with self.assertRaises(ValueError): self.start(at='2026-12-01T00:00:00')
        self.start()
        with self.assertRaises(ValueError): self.start()
        with self.assertRaises(ValueError): self.finish(at='2026-11-30T23:59:59Z')
        with self.assertRaises(ValueError): self.start(2, '2026-12-01T00:00:30Z')
        self.finish()
        with self.assertRaises(ValueError): self.start(2, '2026-12-01T00:00:30Z', 90)

    def test_running_and_historical_snapshots(self):
        self.start()
        self.finish(status='SUCCEEDED', at='2026-12-01T00:02:00Z')
        self.assertEqual(pm.report(self.db, '2026-11-30T23:59:00Z')['totals']['runs'], 0)
        snapshot = pm.report(self.db, '2026-12-01T00:01:01Z')
        self.assertTrue(snapshot['runs'][0]['sla_breached'])
        self.assertEqual(snapshot['runs'][0]['status'], 'RUNNING')

    def test_cli_json_alert(self):
        self.start()
        self.finish()
        result = run([sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--at', '2026-12-01T00:01:00Z', '--json', '--fail-on-alert'], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)['totals']['failed'], 1)

    def test_sql_parameterization_and_validation(self):
        with self.assertRaises(ValueError): pm.start_run(self.db, '', 'id', 1, 60)
        pm.start_run(self.db, "order's", 'id; DROP TABLE attempts;', 1, 60)
        self.assertEqual(pm.report(self.db)['totals']['runs'], 1)

    def test_summary_pipeline_filter_totals_and_historical_semantics(self):
        pm.start_run(self.db, 'orders', 'r1', 1, 120, '2026-12-01T00:00:00Z')
        pm.finish_run(self.db, 'orders', 'r1', 1, 'FAILED', at='2026-12-01T00:00:10Z')
        pm.start_run(self.db, 'orders', 'r1', 2, 120, '2026-12-01T00:00:20Z')
        pm.finish_run(self.db, 'orders', 'r1', 2, 'SUCCEEDED', at='2026-12-01T00:00:50Z')
        pm.start_run(self.db, 'billing', 'b1', 1, 30, '2026-12-01T00:00:00Z')
        pm.finish_run(self.db, 'billing', 'b1', 1, 'FAILED', at='2026-12-01T00:00:45Z')

        full = pm.report(self.db, '2026-12-01T00:01:00Z')
        self.assertEqual(full['totals'], {'running': 0, 'succeeded': 1, 'failed': 1, 'runs': 2, 'retries': 1, 'sla_breaches': 1})

        orders = pm.report(self.db, '2026-12-01T00:01:00Z', pipeline='orders')
        self.assertEqual([r['pipeline'] for r in orders['runs']], ['orders'])
        self.assertEqual(orders['totals'], {'running': 0, 'succeeded': 1, 'failed': 0, 'runs': 1, 'retries': 1, 'sla_breaches': 0})

        billing = pm.report(self.db, '2026-12-01T00:01:00Z', pipeline='billing')
        self.assertEqual([r['pipeline'] for r in billing['runs']], ['billing'])
        self.assertEqual(billing['totals'], {'running': 0, 'succeeded': 0, 'failed': 1, 'runs': 1, 'retries': 0, 'sla_breaches': 1})

        historical = pm.report(self.db, '2026-12-01T00:00:30Z', pipeline='orders')
        self.assertEqual(historical['totals'], {'running': 1, 'succeeded': 0, 'failed': 0, 'runs': 1, 'retries': 1, 'sla_breaches': 0})
        self.assertEqual(historical['runs'][0]['status'], 'RUNNING')

        # Exact-name matching: prefix does not match.
        self.assertEqual(pm.report(self.db, '2026-12-01T00:01:00Z', pipeline='order')['runs'], [])

    def test_summary_pipeline_filter_missing_empty_and_alert_behavior(self):
        # Empty ledger with filter produces zero totals and exits 0 even with --fail-on-alert.
        empty_cli = run(
            [sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--pipeline', 'orders', '--at', '2026-12-01T00:01:00Z', '--fail-on-alert'],
            capture_output=True, text=True,
        )
        self.assertEqual(empty_cli.returncode, 0)
        self.assertEqual(empty_cli.stdout.strip().splitlines(), ['running=0 | succeeded=0 | failed=0 | runs=0 | retries=0 | sla_breaches=0'])

        # Healthy orders pipeline + failing/breached billing pipeline.
        pm.start_run(self.db, 'orders', 'r1', 1, 60, '2026-12-01T00:00:00Z')
        pm.finish_run(self.db, 'orders', 'r1', 1, 'SUCCEEDED', at='2026-12-01T00:00:30Z')
        pm.start_run(self.db, 'billing', 'b1', 1, 30, '2026-12-01T00:00:00Z')
        pm.finish_run(self.db, 'billing', 'b1', 1, 'FAILED', at='2026-12-01T00:00:45Z')

        # Unselected alerting pipeline does not fail alert check on healthy selected pipeline.
        healthy = run(
            [sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--pipeline', 'orders', '--at', '2026-12-01T00:01:00Z', '--json', '--fail-on-alert'],
            capture_output=True, text=True,
        )
        self.assertEqual(healthy.returncode, 0)
        healthy_data = json.loads(healthy.stdout)
        self.assertEqual(healthy_data['totals'], {'running': 0, 'succeeded': 1, 'failed': 0, 'runs': 1, 'retries': 0, 'sla_breaches': 0})
        self.assertEqual([r['pipeline'] for r in healthy_data['runs']], ['orders'])

        # Selected alerting pipeline triggers exit code 2.
        alerting = run(
            [sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--pipeline', 'billing', '--at', '2026-12-01T00:01:00Z', '--json', '--fail-on-alert'],
            capture_output=True, text=True,
        )
        self.assertEqual(alerting.returncode, 2)
        alerting_data = json.loads(alerting.stdout)
        self.assertEqual(alerting_data['totals']['failed'], 1)
        self.assertEqual(alerting_data['totals']['sla_breaches'], 1)

        # Missing pipeline name returns empty runs, zero totals, and exits 0.
        missing = run(
            [sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--pipeline', 'missing', '--at', '2026-12-01T00:01:00Z', '--json', '--fail-on-alert'],
            capture_output=True, text=True,
        )
        self.assertEqual(missing.returncode, 0)
        missing_data = json.loads(missing.stdout)
        self.assertEqual(missing_data['runs'], [])
        self.assertEqual(missing_data['totals'], {'running': 0, 'succeeded': 0, 'failed': 0, 'runs': 0, 'retries': 0, 'sla_breaches': 0})

        # Unfiltered summary retains default alert behavior.
        default_cli = run(
            [sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--at', '2026-12-01T00:01:00Z', '--fail-on-alert'],
            capture_output=True, text=True,
        )
        self.assertEqual(default_cli.returncode, 2)


if __name__ == '__main__':
    unittest.main()
