"""Offline BIDL throughput, submission-cohort latency, and recovery analysis."""
import argparse
import bisect
from collections import defaultdict
import csv
import json
import math
from pathlib import Path


def read_rows(path):
    if not path.exists():
        return []
    with path.open() as stream:
        return list(csv.DictReader(stream))


def percentile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * fraction) - 1)]


def requests(directory):
    path = directory / 'run-request-events.csv'
    if not path.exists():
        raise ValueError(f'Missing required request log: {path}')
    return [dict(submitted=int(row['submitted_us']),
                 completed=int(row['completed_us']) if row['completed_us'] else None,
                 aborted=int(row['aborted_us']) if row.get('aborted_us') else None,
                 weight=int(row['transaction_count'])) for row in read_rows(path)]


def event_index(rows, field):
    events = sorted((row[field], row['weight']) for row in rows if row[field] is not None)
    times, cumulative = [], [0]
    for time, weight in events:
        times.append(time)
        cumulative.append(cumulative[-1] + weight)
    return times, cumulative


def before(index, time):
    return index[1][bisect.bisect_left(index[0], time)]


def analyze(directory, bin_us=100000, cohort_us=1000000, deadlines_us=(50000, 100000),
            reference=None, attack_stop_us=None):
    if bin_us <= 0 or cohort_us <= 0 or any(value <= 0 for value in deadlines_us):
        raise ValueError('Bin, cohort, and deadline durations must be positive')
    rows = requests(directory)
    runtime = read_rows(directory / 'run-runtime.csv')
    config_path = directory / 'run-config.json'
    config = json.loads(config_path.read_text()) if config_path.exists() else {}
    observed_us = int(runtime[-1]['time_ns']) // 1000 if runtime else int(config['simulation_time'] * 1000000)
    if any(row['submitted'] > observed_us or
           (row['completed'] is not None and row['completed'] > observed_us) for row in rows):
        raise ValueError('Request timestamps exceed the recorded observation end')
    submitted = event_index(rows, 'submitted')
    completed = event_index(rows, 'completed')
    aborted = event_index(rows, 'aborted')
    reference_rows = requests(reference) if reference else []
    if reference:
        if [(row['submitted'], row['weight']) for row in rows] != [
                (row['submitted'], row['weight']) for row in reference_rows]:
            raise ValueError('Reference and target must have identical offered request schedules')
        reference_runtime = read_rows(reference / 'run-runtime.csv')
        if not reference_runtime or int(reference_runtime[-1]['time_ns']) // 1000 < observed_us:
            raise ValueError('Reference must cover the target observation interval')
    reference_completed = event_index(reference_rows, 'completed')
    reference_aborted = event_index(reference_rows, 'aborted')
    throughput, recovery = [], []
    for start in range(0, observed_us, bin_us):
        stop = min(observed_us, start + bin_us)
        boundary = stop + 1 if stop == observed_us else stop
        total_submitted = before(submitted, boundary)
        total_completed = before(completed, boundary)
        total_aborted = before(aborted, boundary)
        count = total_completed - before(completed, start)
        throughput.append(dict(start_us=start, stop_us=stop, completed_transactions=count,
                               tps=count * 1000000 / (stop - start),
                               cumulative_completed_transactions=total_completed))
        row = dict(time_us=stop, submitted_transactions=total_submitted,
                   completed_transactions=total_completed, aborted_transactions=total_aborted,
                   outstanding_transactions=total_submitted - total_completed - total_aborted,
                   reference_completed_transactions=None, cumulative_commit_deficit=None,
                   reference_outstanding_transactions=None)
        if reference:
            reference_count = before(reference_completed, boundary)
            row.update(reference_completed_transactions=reference_count,
                       cumulative_commit_deficit=reference_count - total_completed,
                       reference_outstanding_transactions=total_submitted - reference_count -
                       before(reference_aborted, boundary))
        recovery.append(row)
    cohorts = defaultdict(list)
    for row in rows:
        cohorts[row['submitted'] // cohort_us * cohort_us].append(row)
    latency = []
    for start, cohort in sorted(cohorts.items()):
        durations = [row['completed'] - row['submitted'] for row in cohort if row['completed'] is not None]
        for deadline in deadlines_us:
            met = sum(row['completed'] is not None and row['completed'] - row['submitted'] <= deadline
                      for row in cohort)
            censored = sum(row['completed'] is None and row['aborted'] is None and
                           row['submitted'] + deadline > observed_us for row in cohort)
            latency.append(dict(start_us=start, stop_us=start + cohort_us, submitted_requests=len(cohort),
                                completed_requests=len(durations),
                                aborted_requests=sum(row['aborted'] is not None for row in cohort),
                                incomplete_requests=sum(row['completed'] is None and row['aborted'] is None for row in cohort),
                                completion_fraction=len(durations) / len(cohort),
                                completed_only_p50_us=percentile(durations, .5),
                                completed_only_p95_us=percentile(durations, .95),
                                completed_only_p99_us=percentile(durations, .99),
                                deadline_us=deadline, deadline_met_requests=met,
                                deadline_censored_requests=censored,
                                deadline_met_fraction_lower=met / len(cohort),
                                deadline_met_fraction_upper=(met + censored) / len(cohort)))
    stages = read_rows(directory / 'run-bidl-block-stages.csv')
    stage_summary = dict(available=bool(stages))
    if stages:
        completed_before = sum(int(row['executed_at_order']) for row in stages)
        all_slots = sum(int(row['transactions']) for row in stages)
        hits = sum(int(row['executed_at_order']) == int(row['transactions']) and
                   row['local_match_at_order'] == '1' for row in stages)
        post_consensus = 0
        for row in stages:
            starts = []
            if row['normal_started'] == '1' and int(row['normal_completed_slots']) > 0:
                starts.append(int(row['normal_start_ns']))
            if int(row['recovery_first_slots']) > 0:
                starts.append(int(row['recovery_start_ns']))
            post_consensus += bool(starts) and min(starts) >= int(row['ordered_ns'])
        stage_summary.update(node_blocks=len(stages), node_transaction_slots=all_slots,
                             block_speculation_miss_fraction=1 - hits / len(stages),
                             unfinished_slot_fraction_at_order=1 - completed_before / all_slots if all_slots else None,
                             blocks_first_execution_started_after_order=post_consensus,
                             missing_slots_at_order=sum(int(row['missing_at_order']) for row in stages),
                             recovery_repeated_slots=sum(int(row['recovery_repeated_slots']) for row in stages),
                             recovery_first_slots=sum(int(row['recovery_first_slots']) for row in stages),
                             normal_service_ns=sum(int(row['normal_service_ns']) for row in stages),
                             normal_inflight_service_ns=sum(int(row['normal_inflight_service_ns']) for row in stages),
                             recovery_consumed_service_ns=sum(int(row['recovery_consumed_service_ns']) for row in stages),
                             gap_blocked_ns=sum(int(row['gap_blocked_ns']) for row in stages))
        metrics = {row['metric']: row['value'] for row in read_rows(directory / 'run-summary.csv')}
        if 'iors_bidl_speculative_executions' in metrics:
            normal_count = sum(int(row['normal_completed_slots']) for row in stages)
            stage_summary['normal_completed_slots'] = normal_count
            stage_summary['unassigned_normal_completed_slots'] = \
                int(metrics['iors_bidl_speculative_executions']) - normal_count
            if stage_summary['unassigned_normal_completed_slots'] < 0:
                raise ValueError('Block normal execution accounting exceeds the run-wide counter')
    caught_up = None
    if reference and attack_stop_us is not None:
        suffix_ok = True
        for row in reversed(recovery):
            suffix_ok = suffix_ok and row['cumulative_commit_deficit'] <= 0 and \
                row['outstanding_transactions'] <= row['reference_outstanding_transactions']
            if suffix_ok and row['time_us'] >= attack_stop_us:
                caught_up = row['time_us']
    summary = dict(observation_end_us=observed_us, submitted_requests=len(rows),
                   completed_requests=sum(row['completed'] is not None for row in rows),
                   incomplete_requests=sum(row['completed'] is None and row['aborted'] is None for row in rows),
                   attack_stop_us=attack_stop_us, sampled_sustained_catch_up_us=caught_up,
                   sampled_recovery_duration_us=caught_up - attack_stop_us if caught_up is not None else None,
                   recovery_sampling_resolution_us=bin_us, stages=stage_summary,
                   latency_policy='Percentiles cover completed requests only; report alongside completion and deadline bounds.')
    return throughput, latency, recovery, summary


def write_csv(path, rows):
    with path.open('w', newline='') as stream:
        if rows:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--reference', type=Path)
    parser.add_argument('--bin-ms', type=int, default=100)
    parser.add_argument('--cohort-ms', type=int, default=1000)
    parser.add_argument('--deadline-ms', type=int, nargs='+', default=[50, 100])
    parser.add_argument('--attack-stop-s', type=float)
    args = parser.parse_args()
    result = analyze(args.directory, args.bin_ms * 1000, args.cohort_ms * 1000,
                     tuple(value * 1000 for value in args.deadline_ms), args.reference,
                     round(args.attack_stop_s * 1000000) if args.attack_stop_s is not None else None)
    args.output.mkdir(parents=True, exist_ok=False)
    for name, rows in zip(['throughput.csv', 'cohort-latency.csv', 'backlog-recovery.csv'], result[:3]):
        write_csv(args.output / name, rows)
    (args.output / 'summary.json').write_text(json.dumps(result[3], indent=2) + '\n')
    print(json.dumps(result[3], indent=2))


if __name__ == '__main__':
    main()
