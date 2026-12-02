#!/usr/bin/env python3
"""Validate every 0-30G comparison arm; --full retains the entire original workload."""
import argparse
import csv
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--flow-limit', type=int, default=5000)
    parser.add_argument('--request-count', type=int, default=1500)
    parser.add_argument('--full', action='store_true')
    parser.add_argument('--timeout', type=float, default=600)
    parser.add_argument('--max-rss-gib', type=float, default=8)
    parser.add_argument('--loads', nargs='+', type=int, default=[0, 5, 10, 15, 20, 25, 30])
    parser.add_argument('--cases', nargs='+')
    args = parser.parse_args()
    if args.flow_limit < 1 or args.request_count < 1 or args.timeout <= 0 or args.max_rss_gib <= 0:
        parser.error('limits must be positive')
    root = Path(__file__).resolve().parents[2]
    script = root / 'examples/consensus/scripts/slurm/consensus-slurm.py'
    spec = importlib.util.spec_from_file_location('consensus_slurm_validation', script)
    slurm = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(slurm)
    matrix = slurm.select_matrix(json.loads(slurm.DEFAULT_SPEC.read_text()), args.cases, args.loads)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    (output / 'configs').mkdir()
    (output / 'traces').mkdir()
    traces = {}
    records = []
    for index, (name, parameters, axes, seed) in enumerate(slurm.expand(matrix)):
        values = dict(parameters)
        flow = values.get('flowFile', '')
        expected_flows = 0
        if flow:
            if flow not in traces:
                with (root / flow).open() as stream:
                    count = int(next(stream))
                    if args.full:
                        traces[flow] = (str(root / flow), count)
                    else:
                        count = min(count, args.flow_limit)
                        target = output / 'traces' / Path(flow).name
                        with target.open('w') as destination:
                            destination.write(f'{count}\n')
                            for _ in range(count):
                                destination.write(next(stream))
                        traces[flow] = (str(target), count)
            values['flowFile'], expected_flows = traces[flow]
        if not args.full:
            values['applicationStartTime'] = 1.99
            values['requestCount'] = args.request_count
            values['measurementTime'] = args.request_count / float(values['requestRate'])
            values['cooldownTime'] = float(values['simulationTime']) - 1.99 - values['measurementTime']
            if values['cooldownTime'] < 0:
                parser.error('sampled workload does not fit the simulation window')
        config = output / 'configs' / f'task-{index:05d}.conf'
        config.write_text(''.join(f'{key}={str(value).lower() if isinstance(value, bool) else value}\n'
                                  for key, value in sorted(values.items(), key=lambda item: (item[0] != 'preset', item[0]))))
        attempt = output / f'task-{index:05d}'
        command = [sys.executable, str(root / 'examples/consensus/run-experiment.py'),
                   '--config', str(config), '--seed', str(seed), '--run', str(values.get('run', 1)),
                   '--output', str(attempt), '--binary', str(args.binary.resolve())]
        record = {'task': index, 'case': name, 'flow': flow, 'full_workload': args.full,
                  'expected_background_flows': expected_flows}
        try:
            process = subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                stdout, stderr = process.communicate(timeout=args.timeout)
            except subprocess.TimeoutExpired:
                children_file = Path(f'/proc/{process.pid}/task/{process.pid}/children')
                children = children_file.read_text().split() if children_file.exists() else []
                process.send_signal(signal.SIGTERM)
                try:
                    process.communicate(timeout=60)
                except subprocess.TimeoutExpired:
                    for child in children:
                        try:
                            os.killpg(int(child), signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    process.kill()
                    process.communicate()
                raise TimeoutError(f'validation exceeded {args.timeout}s and was stopped')
            status = json.loads((attempt / 'run-status.json').read_text())
            manifest = json.loads((attempt / 'run-manifest.json').read_text())
            with (attempt / 'run-runtime.csv').open() as stream:
                runtime = list(csv.DictReader(stream))[-1]
            expected_requests = int(values['requestCount'])
            checks = {
                'exit': process.returncode == 0,
                'complete': manifest['status'] == 'complete',
                'requests': manifest['completed_requests'] == expected_requests,
                'replicas': manifest['replica_progress_min'] == expected_requests,
                'background': manifest['background_started'] == manifest['background_completed'] == expected_flows,
                'failed_flows': manifest['rdma_failed_flows'] == 0,
                'live_qps': int(runtime['active_qps']) == 0,
                'timers': int(runtime['active_dcqcn_timers']) == 0,
                'memory': status['host_peak_rss_kib'] <= args.max_rss_gib * 1048576,
                'console': (attempt / 'console.log').stat().st_size < 1048576,
            }
            record.update(checks=checks, passed=all(checks.values()),
                          elapsed_seconds=status['host_elapsed_seconds'],
                          peak_rss_mib=status['host_peak_rss_kib'] / 1024,
                          timeout_retransmissions=int(runtime['timeout_retransmissions']),
                          manifest=manifest)
            if not record['passed']:
                record['launcher_stderr'] = stderr[-2000:]
        except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError) as error:
            record.update(passed=False, error=str(error))
        records.append(record)
        (output / 'validation.json').write_text(json.dumps(records, indent=2) + '\n')
        print(json.dumps({key: value for key, value in record.items() if key != 'manifest'}), flush=True)
    return 0 if all(record['passed'] for record in records) else 1


if __name__ == '__main__':
    raise SystemExit(main())
