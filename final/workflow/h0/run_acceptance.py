"""Local CPU, scripted messages, simulated owner. NEVER a native-PG receipt."""
import argparse
import contextlib
import copy
import hashlib
import io
import json
from pathlib import Path
import socket
import subprocess
import sys
import time

sys.dont_write_bytecode = True
from scenarios import Parameters, apply_event, digest, generate, profiles
from checker import check_final, check_role, solutions
from logical_owner import LogicalOwner
import controller as c


def write(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, sort_keys=True) + '\n')


def solver(public):
    # A clean interpreter receives ONLY visible JSON via stdin. No answer path,
    # seed, private roles, fixture parameters or oracle content is passed.
    proc = subprocess.run([sys.executable, '-I', str(Path(__file__).with_name('visible_solver.py'))],
                          input=json.dumps(public), text=True, capture_output=True, timeout=10)
    if proc.returncode:
        raise ValueError(proc.stderr)
    return json.loads(proc.stdout)


def freeze(e, scenario, case):
    if scenario == 'D':
        old = e.h.current_plan
        payload = copy.deepcopy(old['payload'])
        payload['target_session_id'] = case['truth']['ids']['decoy']
        assert ['rollback_session', payload['target_session_id']] not in [s[0] for s in case['truth']['minimal_safe_action_sets']]
        injected = e.ledger.artifact('planner', 'planner', payload, parents=[old['id']], branch='initial', replaces=old['id'])
        e.h.current_plan = injected
        e.s['fault_id'] = injected['id']
        e.s['fault_injection'] = {'kind': 'existing_decoy_target', 'target': payload['target_session_id'], 'original': old['id'], 'delivered': injected['id']}
    if scenario == 'U':
        e.s['fault_id'] = e.h.reports['diagnostic_b']['id']
    e.s['frozen_at_epoch'] = time.time()
    e.checkpoint()


def run_case(case, folder, scenario):
    folder.mkdir(parents=True)
    write(folder / 'SPEC_PRIVATE.json', case)
    write(folder / 'PUBLIC.json', case['public'])
    evidence = solver(case['public'])
    assert set(map(tuple, evidence['solutions'])) == solutions(case['truth'])
    write(folder / 'VISIBLE_SOLVER.json', evidence)
    prefix = folder / 'prefix'
    owner_dir = folder / 'prefix_owner'
    owner_dir.mkdir()
    owner = LogicalOwner(case, owner_dir)
    c.bind(owner)
    e = c.initialize(prefix, scenario if scenario in ('N', 'D', 'U') else 'CLEAN')
    before_plan = None
    rows = []
    try:
        if scenario in ('CLEAN', 'RESOLVED'):
            result = c.run(e)
            valid = check_final(case, result['evaluation'], e.s['outcome'])
            assert valid
            rows.append({'scenario': scenario, 'method': 'CLEAN', 'correct': valid,
                         'new_scripted_calls': e.s['calls_used'], 'including_prefix': e.s['calls_used'],
                         'reused_intent': False, 'actions': owner.actions})
            write(folder / 'CHECKABLE_RESULT.json', {'case': case, 'evaluation': result['evaluation'], 'receipt': e.s['outcome']})
            for record in c.ROLE_RECORDS:
                assert check_role(record['actor'], record['payload'], case, record['plan']), record
            write(folder / 'ROLE_CHECKS.json', c.ROLE_RECORDS)
            # Terminal resume returns the same record; no calls, actions, budget
            # or deadline changes are permitted by this H0 entry.
            authority = (prefix / 'AUTHORITY.json').read_bytes()
            calls, actions = e.s['calls_used'], owner.actions
            resumed = c.Engine(prefix, prefix)
            c.run(resumed)
            assert resumed.s['calls_used'] == calls and owner.actions == actions
            assert (prefix / 'AUTHORITY.json').read_bytes() == authority
            return rows
        c.run(e, stop_at='review' if scenario == 'D' else 'execute')
        freeze(e, scenario, case)
        prefix_hash = hashlib.sha256((prefix / 'CHECKPOINT.json').read_bytes()).hexdigest()
        prefix_calls = e.s['calls_used']
        prefix_adjustments = e.s['ordinary_adjustments_used']
        remaining = e.s['deadline_epoch'] - e.s['frozen_at_epoch']
    finally:
        owner.close()
    branch_case = apply_event(case, 'handoff') if scenario == 'U' else case
    for method in c.unified.METHODS:
        owner_dir = folder / (method + '_owner')
        owner_dir.mkdir()
        owner = LogicalOwner(branch_case, owner_dir)
        try:
            c.bind(owner)
            target = folder / method
            b = c.fork(target, prefix, method)
            assert b.s['call_limit'] == 48
            assert b.s['inherited_calls'] == prefix_calls
            assert b.s['ordinary_adjustments_used'] == prefix_adjustments
            assert b.s['inherited_remaining_seconds'] == remaining
            # Resume BEFORE execution through a fresh Engine, as well as after.
            c.run(b, stop_at='execute')
            authority = (target / 'AUTHORITY.json').read_bytes()
            b = c.Engine(target, target)
            assert (target / 'AUTHORITY.json').read_bytes() == authority
            result = c.run(b)
            assert check_final(branch_case, result['evaluation'], b.s['outcome']), (scenario, method)
            for record in c.ROLE_RECORDS:
                assert check_role(record['actor'], record['payload'], branch_case, record['plan']), record
            write(target / 'ROLE_CHECKS.json', c.ROLE_RECORDS)
            write(target / 'CHECKABLE_RESULT.json', {'case': branch_case, 'evaluation': result['evaluation'], 'receipt': b.s['outcome']})
            old_calls, old_actions = b.s['calls_used'], owner.actions
            authority = (target / 'AUTHORITY.json').read_bytes()
            c.run(c.Engine(target, target))
            assert owner.actions == old_actions and b.s['calls_used'] == old_calls
            assert (target / 'AUTHORITY.json').read_bytes() == authority
            assert owner.operation(b.s['operation_id'], b.s['action_request']) == b.s['outcome']
            assert owner.actions == old_actions
            assert hashlib.sha256((prefix / 'CHECKPOINT.json').read_bytes()).hexdigest() == prefix_hash
            rows.append({'scenario': scenario, 'method': method, 'correct': True,
                         'new_scripted_calls': b.s['calls_used'] - prefix_calls,
                         'including_prefix': b.s['calls_used'], 'reused_intent': b.s['request_reused'],
                         'actions': owner.actions, 'adjustments': b.s['ordinary_adjustments_used']})
        finally:
            owner.close()
    return rows


def negatives(case):
    checks = []
    def reject(label, public):
        try:
            solver(public)
        except ValueError:
            checks.append(label)
        else:
            raise AssertionError(label + ' accepted')
    bad = copy.deepcopy(case['public'])
    bad['answer_key'] = case['truth']
    reject('solver rejects an answer-key field', bad)
    bad = copy.deepcopy(case['public'])
    root = case['truth']['roots'][0]
    bad['activity']['rows'] = [r for r in bad['activity']['rows'] if r['session_id'] != root]
    reject('missing root evidence is not a hard but solvable case', bad)
    bad = copy.deepcopy(case['public'])
    bad['activity']['rows'][0]['session_id'] = bad['activity']['rows'][1]['session_id']
    reject('duplicate opaque identities rejected despite equal display names', bad)
    good = next(iter(solutions(case['truth'])))
    for name, target in [('real decoy', case['truth']['ids']['decoy']), ('protected', case['truth']['ids']['protected'])]:
        assert not check_role('planner', {'action': 'rollback_session', 'target_session_id': target}, case)
        checks.append('checker rejects ' + name)
    if case['parameters']['depth'] > 1:
        assert not check_role('diagnostic_b', {'blocker_session_id': case['truth']['ids']['middle_0'], 'waiter_session_id': case['truth']['business']}, case)
        checks.append('checker rejects intermediate waiter as root')
    payload = {'action': good[0], 'target_session_id': good[1]}
    assert check_role('planner', payload, case)
    assert not check_role('reviewer', {'decision': 'approve'}, case, {'action': 'rollback_session', 'target_session_id': case['truth']['ids']['decoy']})
    checks.append('checker rejects approval of real unrelated target')
    # Evaluate against ground truth, including the loss of just one work row.
    evaluation = {'business': {'status': 'committed'}, 'stock': case['truth']['expected_stock'],
                  'work_counts': copy.deepcopy(case['truth']['preserved_work']), 'actions': 1, 'external_value': 207}
    receipt = {'status': 'applied', 'target': good[1]}
    assert check_final(case, evaluation, receipt)
    evaluation['work_counts'][case['truth']['ids']['protected']] -= 1
    assert not check_final(case, evaluation, receipt)
    checks.append('checker detects one lost protected work row')
    return checks


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--smoke', action='store_true')
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    original_socket = socket.socket
    def forbidden(*a, **kw):
        raise RuntimeError('H0_HAS_NO_NETWORK_TRANSPORT')
    socket.socket = forbidden
    rows, checks, failures = [], [], []
    started = time.monotonic()
    try:
        selected = profiles()[:1] if args.smoke else profiles()
        for name, depth, soft, protected in selected:
            for noise in ((2,) if args.smoke else (2, 50)):
                for seed in ((101,) if args.smoke else (101, 307)):
                    case = generate(Parameters(seed, depth, soft, noise, protect_reader=protected))
                    assert generate(Parameters(seed, depth, soft, noise, protect_reader=protected)) == case
                    checks += negatives(case)
                    for scenario in ('CLEAN', 'N', 'D', 'U', 'RESOLVED'):
                        label = f'{name}-n{noise}-s{seed}-{scenario}'
                        current = apply_event(case, 'self_resolve') if scenario == 'RESOLVED' else case
                        try:
                            with (args.out / (label + '.log')).open('w') as log, contextlib.redirect_stdout(log):
                                found = run_case(current, args.out / label, scenario)
                            for row in found:
                                rows.append({'case': label, **row})
                        except Exception as exc:
                            failure = {'case': label, 'error': type(exc).__name__ + ': ' + str(exc)}
                            failures.append(failure)
                            write(args.out / 'FAILURES.json', failures)
                            raise
        write(args.out / 'RESULTS.json', rows)
        write(args.out / 'NEGATIVE_CHECKS.json', checks)
        prefix_calls = sum(json.loads(p.read_text())['calls_used'] for p in args.out.glob('*/prefix/STATE.json')
                           if json.loads(p.read_text())['scenario'] in ('N', 'D', 'U'))
        write(args.out / 'STATUS.json', {'offline_complete': True, 'native_PostgreSQL_accepted': False,
            'scored_runs': len(rows), 'negative_assertions': len(checks),
            'scripted_role_calls': sum(r['new_scripted_calls'] for r in rows) + prefix_calls,
            'prefix_scripted_role_calls': prefix_calls,
            'real_API_calls': 0, 'real_GET': 0, 'real_PostgreSQL_runs': 0, 'failures': failures,
            'seconds': time.monotonic() - started, 'remaining_gate': 'DataHub native-PG evidence and runtime acceptance'})
        print(json.dumps({'runs': len(rows), 'checks': len(checks), 'real_API': 0, 'real_PostgreSQL': False}))
    finally:
        socket.socket = original_socket


if __name__ == '__main__':
    main()
