"""Read-only second pass over saved H0 results, budgets and owner journals."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
from checker import check_final, check_role


def load(path):
    return json.loads(path.read_text())


def run(folder):
    status = load(folder / 'STATUS.json')
    assert status['real_API_calls'] == status['real_GET'] == status['real_PostgreSQL_runs'] == 0
    results = load(folder / 'RESULTS.json')
    checked, clean, recoveries, reusable, zero_action = 0, 0, 0, 0, 0
    all_scripted_calls = 0
    for receipt_path in sorted(folder.glob('*/**/CHECKABLE_RESULT.json')):
        record = load(receipt_path)
        assert check_final(record['case'], record['evaluation'], record['receipt'])
        base = receipt_path.parent
        if (base / 'STATE.json').exists():
            run_folder, owner_folder = base, base.parent / (base.name + '_owner')
            state = load(run_folder / 'STATE.json')
            prefix = load(base.parent / 'prefix/STATE.json')
            assert state['inherited_calls'] == prefix['calls_used']
            assert state['inherited_adjustments'] == prefix['ordinary_adjustments_used']
            assert state['inherited_remaining_seconds'] == prefix['deadline_epoch'] - prefix['frozen_at_epoch']
            assert state['prefix_checkpoint_sha256'] == hashlib.sha256((base.parent / 'prefix/CHECKPOINT.json').read_bytes()).hexdigest()
            recoveries += 1
            reusable += state['request_reused']
            if state['request_reused']:
                assert state['method'] == 'CUTOFF' and state['scenario'] == 'N'
            all_scripted_calls += state['calls_used'] - state['inherited_calls']
        else:
            run_folder, owner_folder = base / 'prefix', base / 'prefix_owner'
            state = load(run_folder / 'STATE.json')
            clean += 1
            all_scripted_calls += state['calls_used']
        authority = load(run_folder / 'AUTHORITY.json')
        assert authority['deadline_epoch'] == state['deadline_epoch']
        assert authority['calls_used'] == state['calls_used'] <= state['call_limit'] == 48
        assert state['ordinary_adjustments_used'] <= 1
        assert not authority['uncheckpointed_call']
        for role_record in load(base / 'ROLE_CHECKS.json'):
            assert check_role(role_record['actor'], role_record['payload'], record['case'], role_record['plan'])
        with sqlite3.connect('file:' + str((owner_folder / 'operations.sqlite').resolve()) + '?mode=ro', uri=True) as db:
            rows = db.execute('SELECT id,status,receipt FROM operations').fetchall()
        assert len(rows) == 1
        assert json.loads(rows[0][2]) == record['receipt']
        assert rows[0][1] in ('applied', 'no_op')
        if rows[0][1] == 'no_op':
            assert record['evaluation']['actions'] == 0
            zero_action += 1
        checked += 1
    prefixes = [load(p) for p in folder.glob('*/prefix/STATE.json') if load(p)['scenario'] in ('N', 'D', 'U')]
    prefix_calls = sum(p['calls_used'] for p in prefixes)
    all_scripted_calls += prefix_calls
    assert checked == len(results)
    assert all(row['correct'] for row in results)
    return {'passed': True, 'scored_runs': checked, 'clean_or_resolved': clean, 'recovery_branches': recoveries,
            'frozen_prefixes': len(prefixes), 'prefix_scripted_calls': prefix_calls,
            'all_scripted_calls_including_prefixes': all_scripted_calls,
            'cutoff_intents_reused': reusable, 'zero_action_completions': zero_action,
            'native_PostgreSQL': False, 'new_real_API_calls': 0,
            'old_status_count_note': 'full_attempt02 scripted_role_calls excludes prefix calls; this independent receipt supplies the complete count without rewriting it'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('folder', type=Path)
    print(json.dumps(run(parser.parse_args().folder), indent=2))
