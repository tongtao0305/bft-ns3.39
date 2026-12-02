import csv
import json
from pathlib import Path
import tempfile
import unittest

from analyze_bidl import analyze


class BidlOfflineAnalysisTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def run_logs(self, name, events, end=300000):
        directory = self.root / name
        directory.mkdir()
        fields = ['submitted_us', 'completed_us', 'aborted_us', 'transaction_count']
        with (directory / 'run-request-events.csv').open('w', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(fields)
            writer.writerows(events)
        (directory / 'run-runtime.csv').write_text(f'time_ns\n{end * 1000}\n')
        (directory / 'run-config.json').write_text(json.dumps(dict(simulation_time=end / 1000000)))
        return directory

    def test_boundaries_weights_and_final_endpoint(self):
        directory = self.run_logs('boundaries', [(0, 100000, '', 2), (1, 200000, '', 3),
                                                  (2, 300000, '', 4)])
        throughput, _, recovery, summary = analyze(directory)
        self.assertEqual([row['completed_transactions'] for row in throughput], [0, 2, 7])
        self.assertEqual(recovery[-1]['outstanding_transactions'], 0)
        self.assertFalse(summary['stages']['available'])

    def test_cohorts_include_slow_and_censored_requests(self):
        directory = self.run_logs('cohorts', [(0, 200000, '', 1), (0, '', '', 1),
                                               (290000, '', '', 1)])
        _, latency, _, _ = analyze(directory, cohort_us=100000, deadlines_us=(50000,))
        self.assertEqual(latency[0]['completed_only_p99_us'], 200000)
        self.assertEqual(latency[0]['completion_fraction'], .5)
        self.assertEqual(latency[0]['deadline_met_fraction_upper'], 0)
        self.assertEqual(latency[1]['deadline_censored_requests'], 1)
        self.assertEqual(latency[1]['deadline_met_fraction_upper'], 1)

    def test_reference_recovery_is_sustained_and_missing_requests_are_not_success(self):
        reference = self.run_logs('reference', [(0, 50000, '', 1), (100000, 150000, '', 1)])
        target = self.run_logs('target', [(0, 180000, '', 1), (100000, 280000, '', 1)])
        _, _, recovery, summary = analyze(target, reference=reference, attack_stop_us=100000)
        self.assertEqual([row['cumulative_commit_deficit'] for row in recovery], [1, 1, 0])
        self.assertEqual(summary['sampled_sustained_catch_up_us'], 300000)
        stalled = self.run_logs('stalled', [(0, 180000, '', 1), (100000, '', '', 1)])
        *_, summary = analyze(stalled, reference=reference, attack_stop_us=100000)
        self.assertIsNone(summary['sampled_sustained_catch_up_us'])

    def test_reference_schedule_must_match(self):
        reference = self.run_logs('reference', [(0, 50000, '', 1)])
        target = self.run_logs('target', [(1, 50000, '', 1)])
        with self.assertRaises(ValueError):
            analyze(target, reference=reference)

    def test_late_execution_completion_is_not_automatically_serial(self):
        directory = self.run_logs('stages', [(0, 200000, '', 1)])
        fields = ['transactions', 'executed_at_order', 'local_match_at_order', 'normal_started',
                  'normal_completed_slots', 'normal_start_ns', 'ordered_ns', 'missing_at_order',
                  'recovery_repeated_slots', 'recovery_first_slots', 'recovery_start_ns',
                  'normal_service_ns', 'normal_inflight_service_ns', 'recovery_consumed_service_ns',
                  'gap_blocked_ns']
        row = dict.fromkeys(fields, 0)
        row.update(transactions=2, executed_at_order=1, local_match_at_order=1,
                   normal_started=1, normal_completed_slots=2, normal_start_ns=50,
                   ordered_ns=100, normal_service_ns=30)
        with (directory / 'run-bidl-block-stages.csv').open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerow(row)
        *_, summary = analyze(directory)
        self.assertEqual(summary['stages']['block_speculation_miss_fraction'], 1)
        self.assertEqual(summary['stages']['unfinished_slot_fraction_at_order'], .5)
        self.assertEqual(summary['stages']['blocks_first_execution_started_after_order'], 0)


if __name__ == '__main__':
    unittest.main()
