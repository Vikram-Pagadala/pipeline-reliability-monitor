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


if __name__ == '__main__':
    unittest.main()
