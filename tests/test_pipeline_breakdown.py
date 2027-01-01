"""Synthetic point-in-time pipeline reliability summaries."""

import json
import tempfile
import unittest
from pathlib import Path
from subprocess import run
import sys

import pipeline_monitor as pm


def at(seconds):
    return f'2026-12-01T00:{seconds // 60:02d}:{seconds % 60:02d}Z'


class PipelineBreakdownTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = str(Path(tmp.name) / 'ledger.db')
        # This run fails once, then succeeds after its end-to-end SLA.
        pm.start_run(self.db, 'orders', 'r1', 1, 30, at(0))
        pm.finish_run(self.db, 'orders', 'r1', 1, 'FAILED', at=at(10))
        pm.start_run(self.db, 'orders', 'r1', 2, 30, at(20))
        pm.finish_run(self.db, 'orders', 'r1', 2, 'SUCCEEDED', at=at(40))
        pm.start_run(self.db, 'orders', 'r2', 1, 60, at(5))
        pm.finish_run(self.db, 'orders', 'r2', 1, 'FAILED', at=at(15))
        pm.start_run(self.db, 'orders', 'r3', 1, 100, at(35))
        pm.start_run(self.db, 'billing', 'r1', 1, 100, at(5))
        pm.start_run(self.db, 'future', 'r1', 1, 30, at(60))

    def cli(self, *args):
        return run([sys.executable, pm.__file__, '--db', self.db, 'summary',
                    *args], capture_output=True, text=True)

    def test_terminal_rates_count_logical_runs_and_preserve_totals(self):
        result = pm.report(self.db, at(50), by_pipeline=True)
        baseline = pm.report(self.db, at(50))
        self.assertEqual({k: result[k] for k in baseline}, baseline)
        self.assertNotIn('by_pipeline', baseline)
        self.assertEqual(result['by_pipeline'], {
            'billing': {'running': 1, 'succeeded': 0, 'failed': 0, 'runs': 1,
                        'retries': 0, 'sla_breaches': 0, 'success_rate': None,
                        'failure_rate': None},
            'orders': {'running': 1, 'succeeded': 1, 'failed': 1, 'runs': 3,
                       'retries': 1, 'sla_breaches': 1, 'success_rate': 0.5,
                       'failure_rate': 0.5},
        })
        for key, total in result['totals'].items():
            self.assertEqual(sum(group[key] for group in result['by_pipeline'].values()), total)
        self.assertEqual(list(result['by_pipeline']), ['billing', 'orders'])

    def test_historical_snapshots_before_between_and_after_retries(self):
        for second, status_counts, retries, success, failure in [
            (9, (2, 0, 0), 0, None, None),
            (12, (1, 0, 1), 0, 0.0, 1.0),
            (19, (0, 0, 2), 0, 0.0, 1.0),
            (25, (1, 0, 1), 1, 0.0, 1.0),
            (40, (1, 1, 1), 1, 0.5, 0.5),
        ]:
            with self.subTest(second=second):
                counts = pm.report(self.db, at(second), by_pipeline=True)['by_pipeline']
                orders = counts['orders']
                self.assertEqual(tuple(orders[key] for key in ('running', 'succeeded', 'failed')), status_counts)
                self.assertEqual(orders['retries'], retries)
                self.assertEqual(orders['success_rate'], success)
                self.assertEqual(orders['failure_rate'], failure)
                self.assertNotIn('future', counts)
                self.assertIsNone(counts['billing']['success_rate'])

    def test_stale_counts_and_exact_pipeline_filter(self):
        result = pm.report(self.db, at(50), stale_after=10, by_pipeline=True)
        self.assertEqual(result['by_pipeline']['billing']['stale'], 1)
        self.assertEqual(result['by_pipeline']['orders']['stale'], 1)
        self.assertEqual(result['totals']['stale'], 2)
        self.assertEqual(sum(group['stale'] for group in result['by_pipeline'].values()), 2)
        filtered = pm.report(self.db, at(50), pipeline='billing', by_pipeline=True)
        self.assertEqual(list(filtered['by_pipeline']), ['billing'])
        self.assertNotIn('stale', filtered['by_pipeline']['billing'])
        self.assertEqual(pm.report(self.db, at(50), pipeline='bill', by_pipeline=True)['by_pipeline'], {})
        empty = pm.report(self.db, '2026-11-30T23:59:00Z', by_pipeline=True)
        self.assertEqual(empty['by_pipeline'], {})
        self.assertEqual(empty['totals']['runs'], 0)

    def test_cli_json_terminal_and_alerts(self):
        expected = pm.report(self.db, at(50), by_pipeline=True)
        result = self.cli('--by-pipeline', '--json', '--at', at(50), '--fail-on-alert')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(json.loads(result.stdout), expected)
        plain = self.cli('--by-pipeline', '--at', at(50))
        self.assertEqual(plain.returncode, 0, plain.stderr)
        self.assertIn("Pipeline 'orders':", plain.stdout)
        self.assertIn('success_rate=50.0% | failure_rate=50.0%', plain.stdout)
        self.assertIn("Pipeline 'billing':", plain.stdout)
        self.assertIn('success_rate=n/a | failure_rate=n/a', plain.stdout)
        healthy = self.cli('--by-pipeline', '--pipeline', 'billing', '--json',
                           '--at', at(50), '--fail-on-alert')
        self.assertEqual(healthy.returncode, 0, healthy.stderr)
        self.assertEqual(list(json.loads(healthy.stdout)['by_pipeline']), ['billing'])

    def test_existing_csv_is_unchanged_and_combination_is_explicitly_rejected(self):
        result = self.cli('--csv', '--at', at(50))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines()[0],
                         'pipeline,run_id,attempts,status,elapsed_seconds,sla_seconds,sla_breached')
        bad = self.cli('--csv', '--by-pipeline', '--at', at(50))
        self.assertEqual(bad.returncode, 2)
        self.assertEqual(bad.stdout, '')
        self.assertIn('--by-pipeline is not supported with --csv', bad.stderr)

    def test_terminal_pipeline_names_do_not_render_control_characters(self):
        pm.start_run(self.db, 'line\nbreak', 'r1', 1, 60, at(10))
        result = self.cli('--by-pipeline', '--at', at(50))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Pipeline 'line\\nbreak':", result.stdout)
        self.assertNotIn('line\nbreak', result.stdout)
