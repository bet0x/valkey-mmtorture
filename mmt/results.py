# Copyright (c) 2026 Alberto Ferrer. MIT License, see LICENSE.
"""The one result format of all modes.

Each run directory has summary.json (all data, for scripts) and summary.txt (for people). Each run also appends one
line to results.jsonl in the output directory (--out): the mode, the run directory, the verdict, the start and end
time and the short figures of the run. Verdicts: PASS, FAIL (a check failed), CHECK (soak: a memory growth flag or load
errors; a person must look), ERROR (the setup or the harness failed).
"""
import json
import os
import time


def now_iso(t=None):
    return time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(t))


def write_summary(run_dir, S, text):
    """Write summary.json (S) and summary.txt (text) to the run directory."""
    with open(os.path.join(run_dir, 'summary.json'), 'w') as f:
        json.dump(S, f, indent=1, default=str)
    with open(os.path.join(run_dir, 'summary.txt'), 'w') as f:
        f.write(text if text.endswith('\n') else text + '\n')


def record(out_dir, mode, run_dir, verdict, start, brief):
    """Append the line of one run to <out_dir>/results.jsonl."""
    row = {'mode': mode, 'run': run_dir, 'verdict': verdict, 'start': now_iso(start), 'end': now_iso(),
           'duration_s': round(time.time() - start, 1)}
    row.update(brief or {})
    try:
        os.makedirs(out_dir, exist_ok=True)
        with open(os.path.join(out_dir, 'results.jsonl'), 'a') as f:
            f.write(json.dumps(row, default=str) + '\n')
    except OSError:
        pass
    return row


def record_from_summary(out_dir, mode, run_dir, start, keys=()):
    """Append the line of a run from its summary.json (the verdict and the given keys)."""
    try:
        S = json.load(open(os.path.join(run_dir, 'summary.json')))
    except (OSError, ValueError):
        S = {'verdict': 'ERROR', 'error': 'no summary.json'}
    brief = {k: S.get(k) for k in keys if k in S}
    if 'checks' in S:
        brief['checks'] = {k: v.get('status') for k, v in S['checks'].items() if isinstance(v, dict)}
    return record(out_dir, mode, run_dir, S.get('verdict', 'ERROR'), start, brief)
