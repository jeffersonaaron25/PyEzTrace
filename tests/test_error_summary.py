import json
import os
import stat
import subprocess
import sys

from pyeztrace.error_summary import summarize
from pyeztrace.inspection import Snapshot


def row(cid, fn, event='error', parent=None, run='r1', **fields):
    return dict(schema_version=1, run_id=run, function=fn,
                data=dict(call_id=cid, parent_id=parent, event=event, **fields))


def write(tmp_path, items):
    log = tmp_path / 'sample.jsonl'
    log.write_text(''.join(json.dumps(item) + '\n' for item in items))
    return log


def invoke(log, *args):
    return subprocess.run([sys.executable, '-m', 'pyeztrace.cli', 'errors', str(log), *args],
                          text=True, capture_output=True, timeout=10)


def test_prefers_failing_children_without_claiming_propagation(tmp_path):
    log = write(tmp_path, [
        row('a', 'request'),
        row('b', 'fetch_rates', parent='a', exception_type='TimeoutError', origin='rates.py:42'),
        row('c', 'parse_currency', parent='a', exception_type='ValueError'),
    ])
    result = invoke(log, '--summary', '--json')
    assert result.returncode == 0, result.stderr
    output = json.loads(result.stdout)
    assert output['status'] == 'observed_failure'
    assert output['failures'] == [
        {'call_id': 'b', 'path': ['request', 'fetch_rates'], 'exception_type': 'TimeoutError', 'origin': 'rates.py:42'},
        {'call_id': 'c', 'path': ['request', 'parse_currency'], 'exception_type': 'ValueError'},
    ]
    assert output['omitted'] == 1
    assert 'ancestor_errors_not_linked' in output['warnings']
    assert [c['call_id'] for c in json.loads(invoke(log).stdout)['data']] == ['a', 'b', 'c']


def test_explicit_run_selection_never_crosses_runs(tmp_path):
    log = write(tmp_path, [
        row('a', 'wrong_run', run='r1'),
        row('b', 'fail', parent='a', run='r2'),
    ])
    assert json.loads(invoke(log, '--summary', '--json').stdout)['status'] == 'run_required'
    output = json.loads(invoke(log, '--summary', '--json', '--run', 'r2').stdout)
    assert output['run_id'] == 'r2' and output['failures'][0]['path'] == ['fail']
    assert 'missing_parent' in output['warnings']
    assert invoke(log, '--summary', '--run', 'missing').returncode == 1


def test_incomplete_corrupt_success_and_cycle(tmp_path):
    log = write(tmp_path, [row('a', 'open_call', 'start')])
    with log.open('a') as f:
        f.write('not json\n')
    output = summarize(Snapshot(log))
    assert output['status'] == 'insufficient_evidence'
    assert set(output['warnings']) == {'malformed_records', 'missing_terminal_event'}
    assert summarize(Snapshot(write(tmp_path, [row('a', 'done', 'end')])))['status'] == 'no_recorded_failure'
    output = summarize(Snapshot(write(tmp_path, [row('a', 'cycled', parent='a')])))
    assert 'cyclic_ancestry' in output['warnings']
    assert output['status'] == 'observed_failure'


def test_compact_output_limits_and_opt_in(tmp_path):
    raw = 'SYNTHETIC_PRIVATE' * 1000
    log = write(tmp_path, [
        row('parent', '界' * 80, 'end'),
        *(row('id' + str(i), '猫' * 80, parent='parent', payload=raw, origin='/private/directory/file.py:12')
          for i in range(10)),
    ])
    for fmt in ('json',):
        r = invoke(log, '--summary', '--format', fmt)
        assert r.returncode == 0, r.stderr
        assert len(r.stdout.encode()) <= 1024
        assert raw not in r.stdout and '/private' not in r.stdout
        output = json.loads(r.stdout)
        assert 0 < len(output['failures']) <= 3
        assert output['omitted'] + len(output['failures']) == 10
        assert json.loads(invoke(log, '--summary', '--format', fmt).stdout) == output
    text = invoke(log, '--summary')
    assert text.returncode == 0 and text.stdout.isascii()
    assert len(text.stdout.encode()) <= 1024 and raw not in text.stdout
    assert text.stdout.startswith('FAIL | run=r1\n')
    assert text.stdout == invoke(log, '--summary', '--format', 'text').stdout
    assert invoke(log, '--summary', '--cursor', 'abc').stderr == 'INPUT_ERROR | invalid_arguments\n'
    assert invoke(log, '--json').returncode == 2
    assert len(json.loads(invoke(log, '--summary', '--json', '--limit', '1').stdout)['failures']) == 1


def test_real_capture_keeps_release_redaction_and_permissions(tmp_path):
    script = """
from pyeztrace import trace
from pyeztrace.setup import Setup
Setup.initialize("PatchCheck", log_file="pilot.log", log_dir=".", file_format="json", disable_file_logging=False)
@trace(stack=True, redact_value_patterns=[r"SYNTHETIC_PRIVATE"])
def inner(value):
    raise ValueError("Synthetic marker: " + value)
@trace()
def outer():
    inner("SYNTHETIC_PRIVATE")
try:
    outer()
except ValueError:
    pass
"""
    env = os.environ.copy()
    env['PYTHONPATH'] = os.getcwd()
    run = subprocess.run([sys.executable, '-c', script], cwd=tmp_path, env=env,
                         text=True, capture_output=True, timeout=10, check=True)
    log = tmp_path / 'pilot.log'
    assert 'SYNTHETIC_PRIVATE' not in log.read_text()
    assert 'SYNTHETIC_PRIVATE' not in run.stdout + run.stderr
    if os.name == 'posix':
        assert stat.S_IMODE(log.stat().st_mode) & 0o077 == 0
    data = json.loads(invoke(log, '--summary', '--json').stdout)
    first = data['failures'][0]
    assert first['exception_type'] == 'ValueError' and first['path'][-2:] == ['outer', 'inner']
    assert 'origin' not in first


def test_text_and_json_present_same_small_trace(tmp_path):
    log = write(tmp_path, [
        row('root', 'load_invoice', event='end'),
        row('leaf', 'parse_invoice', parent='root', exception_type='ValueError', origin='invoice.py:42'),
    ])
    plain = invoke(log, '--summary')
    assert plain.stdout == (
        'FAIL | run=r1\n'
        'leaf | ValueError | load_invoice > parse_invoice | invoice.py:42\n'
        'omitted | 0\n'
    )
    data = json.loads(invoke(log, '--summary', '--json').stdout)
    assert data['run_id'] == 'r1' and data['omitted'] == 0
    assert data['failures'] == [{
        'call_id': 'leaf', 'path': ['load_invoice', 'parse_invoice'],
        'exception_type': 'ValueError', 'origin': 'invoice.py:42',
    }]


def test_summary_error_never_echoes_absolute_paths(tmp_path):
    marker = tmp_path / "PRIVATE_MARKER"
    text = invoke(marker, '--summary')
    machine = invoke(marker, '--summary', '--json')
    assert text.returncode == machine.returncode == 1
    assert text.stderr == 'INPUT_ERROR | io_error\n'
    assert json.loads(machine.stderr)['error'] == {'code': 'io_error'}
