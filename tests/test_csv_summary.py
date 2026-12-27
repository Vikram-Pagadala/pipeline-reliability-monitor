import csv
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pipeline_monitor as pm


class CsvSummaryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = str(Path(tmp.name) / 'ledger.db')

    def summary(self, *args):
        return subprocess.run(
            [sys.executable, 'pipeline_monitor.py', '--db', self.db, 'summary', '--csv', *args],
            capture_output=True,
        )

    def test_empty_export_has_stable_header(self):
        result = self.summary('--fail-on-alert')
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = csv.reader(io.StringIO(result.stdout.decode(), newline=''))
        self.assertEqual(list(rows), [
            ['pipeline', 'run_id', 'attempts', 'status', 'elapsed_seconds', 'sla_seconds', 'sla_breached']
        ])

    def test_retry_snapshot_quotes_identifiers_and_omits_detail(self):
        pipeline = 'orders, "daily"'
        run_id = 'run\n42'
        pm.start_run(self.db, pipeline, run_id, 1, 60, '2026-12-01T00:00:00Z')
        pm.finish_run(self.db, pipeline, run_id, 1, 'FAILED', 'synthetic-detail', '2026-12-01T00:00:20Z')
        pm.start_run(self.db, pipeline, run_id, 2, 60, '2026-12-01T00:00:30Z')
        pm.finish_run(self.db, pipeline, run_id, 2, 'SUCCEEDED', at='2026-12-01T00:01:10Z')
        pm.start_run(self.db, 'other', 'other', 1, 10, '2026-12-01T00:00:00Z')

        for at, status, attempts, elapsed, breached, code in [
            ('00:00:25', 'FAILED', '1', '20.0', 'False', 2),
            ('00:00:40', 'RUNNING', '2', '40.0', 'False', 0),
            ('00:02:00', 'SUCCEEDED', '2', '70.0', 'True', 2),
        ]:
            with self.subTest(at=at):
                result = self.summary('--pipeline', pipeline, '--at', f'2026-12-01T{at}Z', '--fail-on-alert')
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertNotIn(b'synthetic-detail', result.stdout)
                rows = csv.DictReader(io.StringIO(result.stdout.decode(), newline=''))
                self.assertEqual(list(rows), [{
                    'pipeline': pipeline, 'run_id': run_id, 'attempts': attempts, 'status': status,
                    'elapsed_seconds': elapsed, 'sla_seconds': '60', 'sla_breached': breached,
                }])

    def test_csv_and_json_cannot_be_combined(self):
        result = self.summary('--json')
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, b'')
        self.assertIn(b'not allowed', result.stderr)
