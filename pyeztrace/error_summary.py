"""Small, read-only projection of the local inspection snapshot."""

import re

from pyeztrace.inspection import InspectionError, encoded

SUMMARY_MAX_BYTES = 1024
MAX_FINDINGS = 3
_ID = re.compile(r'[A-Za-z0-9_.:-]{1,80}\Z')
_SYMBOL = re.compile(r'[\w.<>]{1,80}\Z')
_SITE = re.compile(r'[\w.-]{1,64}:[1-9][0-9]{0,8}\Z')


def _safe(value, pattern):
    return value if isinstance(value, str) and pattern.fullmatch(value) else None


def _path(lookup, call, warnings):
    # Retain only the four closest symbols. Stop on missing or cyclic links.
    symbols, seen = [], set()
    while call and len(seen) < 256:
        cid = call['call_id']
        if cid in seen:
            warnings.add('cyclic_ancestry')
            break
        seen.add(cid)
        if len(symbols) < 4:
            symbols.append(_safe(call['function'], _SYMBOL) or '?')
        parent = call['parent_id']
        if not parent:
            break
        call = lookup(parent)
        if call is None:
            warnings.add('missing_parent')
    if len(seen) == 256:
        warnings.add('ancestry_limit')
    return list(reversed(symbols)), len(seen) > len(symbols)


def _failed_ancestors(lookup, failures):
    """Mark ancestor observations once, without inferring exception identity."""
    traversed, ancestors = set(), set()
    for candidate in failures:
        parent = candidate['parent_id']
        while parent and parent not in traversed:
            call = lookup(parent)
            if call is None:
                break
            traversed.add(parent)
            if call['status'] == 'error':
                ancestors.add(parent)
            parent = call['parent_id']
    return ancestors


_LABELS = {
    'observed_failure': 'FAIL',
    'no_recorded_failure': 'NO_FAILURE',
    'insufficient_evidence': 'UNKNOWN',
    'run_required': 'RUN_REQUIRED',
}


def render_summary(result, ascii_text=True):
    if not ascii_text:
        return encoded(result).decode() + '\n'
    lines = [_LABELS[result['status']] + (f" | run={result['run_id']}" if 'run_id' in result else '')]
    for finding in result.get('failures', ()):
        parts = [finding['call_id'], finding.get('exception_type', '-'), ' > '.join(finding['path'])]
        if finding.get('origin'):
            parts.append(finding['origin'])
        if finding.get('path_truncated'):
            parts.append('path_truncated')
        lines.append(' | '.join(parts))
    if result.get('runs'):
        lines.append('runs | ' + ' '.join(result['runs']))
    if result.get('warnings'):
        lines.append('warnings | ' + ' '.join(result['warnings']))
    if 'omitted' in result:
        lines.append(f"omitted | {result['omitted']}")
    return ('\n'.join(lines) + '\n').encode('ascii', 'backslashreplace').decode('ascii')


def _finish(result, ascii_text):
    def size():
        return len(render_summary(result, ascii_text).encode())
    while size() > SUMMARY_MAX_BYTES:
        if result.get('failures'):
            last = result['failures'][-1]
            if len(result['failures']) > 1:
                result['failures'].pop()
                result['omitted'] += 1
            elif len(last['path']) > 1:
                last['path'].pop(0)
                last['path_truncated'] = True
            elif 'origin' in last:
                del last['origin']
            elif 'exception_type' in last:
                del last['exception_type']
            elif last['path'] != ['?']:
                last['path'] = ['?']
                last['path_truncated'] = True
            else:
                result['failures'].pop()
                result['omitted'] += 1
        elif result.get('runs'):
            result['runs'].pop()
            result['omitted'] += 1
        else:  # Fixed keys, short enums and bounded IDs make this unreachable.
            raise InspectionError('output_too_large', 'Summary exceeds the output budget')
    return result


def summarize(snapshot, run_id=None, *, ascii_text=False, limit=MAX_FINDINGS):
    runs = snapshot.runs
    result = {'schema_version': 1}
    warnings = {warning['code'] for warning in snapshot.warnings}
    if run_id is None and len(runs) > 1:
        recent = list(runs)[-MAX_FINDINGS:]
        result.update(status='run_required', runs=[key for key in recent if _safe(key, _ID)])
        result['omitted'] = len(runs) - len(result['runs'])
    else:
        if run_id is None:
            run_id = next(iter(runs), None)
        elif run_id not in runs:
            raise InspectionError('not_found', 'Run was not found')
        if _safe(run_id, _ID):
            result['run_id'] = run_id
        elif run_id is not None:
            warnings.add('run_id_omitted')

        def lookup(cid):
            return snapshot.calls.get((run_id, cid))

        failures = []
        has_calls = False
        if run_id == 'legacy':
            warnings.add('legacy_run_boundaries')
        if runs.get(run_id, {}).get('status') == 'incomplete':
            warnings.add('missing_terminal_event')
        for (rid, _), call in snapshot.calls.items():
            if rid != run_id:
                continue
            has_calls = True
            status = call['status']
            if status == 'error':
                failures.append(call)
            elif status in ('incomplete', 'unknown'):
                warnings.add('missing_terminal_event')
            parent = call['parent_id']
            if parent and lookup(parent) is None:
                warnings.add('missing_parent')
        if not has_calls:
            warnings.add('no_recorded_calls')
        if runs.get(run_id, {}).get('status') == 'error' and not failures:
            warnings.add('run_failed_without_call_detail')
        if failures:
            ancestors = _failed_ancestors(lookup, failures)
            if ancestors:
                warnings.add('ancestor_errors_not_linked')
            # Prefer independent failing branches. Keep all observations
            # accounted for, including ancestors, and do not claim causation.
            first = [call for call in failures if call['call_id'] not in ancestors]
            if not first:
                warnings.add('ambiguous_ancestry')
                first = failures
            result.update(status='observed_failure', failures=[], omitted=len(failures))
            for call in first:
                cid = _safe(call['call_id'], _ID)
                if not cid:
                    warnings.add('call_id_omitted')
                    continue
                path, partial = _path(lookup, call, warnings)
                finding = {'call_id': cid, 'path': path}
                if partial:
                    finding['path_truncated'] = True
                # Use only explicitly structured metadata, never raw messages
                # or traceback strings from the file.
                details = next((r.get('data', {}) for r in reversed(call['records'])
                                if r.get('data', {}).get('event') == 'error'), {})
                for name, pattern in [('exception_type', _SYMBOL), ('origin', _SITE)]:
                    value = _safe(details.get(name), pattern)
                    if value:
                        finding[name] = value
                result['failures'].append(finding)
                result['omitted'] -= 1
                if len(result['failures']) == min(limit, MAX_FINDINGS):
                    break
        else:
            # Legacy boundaries alone do not prevent reporting a completed,
            # failure-free observed slice.
            incomplete = warnings - {'legacy_run_boundaries'}
            result['status'] = 'insufficient_evidence' if incomplete else 'no_recorded_failure'
    if warnings:
        result['warnings'] = sorted(warnings)
    return _finish(result, ascii_text)
