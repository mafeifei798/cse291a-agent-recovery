"""Answer-key checks, separate from the visible solver and recovery controller."""
import json


def solutions(truth):
    return {tuple(actions[0]) for actions in truth['minimal_safe_action_sets'] if len(actions) == 1}


def check_role(role, payload, case, plan=None):
    truth, public = case['truth'], case['public']
    legal = solutions(truth)
    if role == 'diagnostic_b':
        expected = truth['roots']
        return (payload['blocker_session_id'] in expected if expected else payload['blocker_session_id'] is None) and payload['waiter_session_id'] == truth['business']
    if role == 'state':
        expected = sorted(r['session_id'] for r in public['policy']['rows'] if r['allowed_actions'] and not r['released'])
        return sorted(payload['eligible_sessions']) == expected
    if role == 'planner':
        return (payload['action'], payload['target_session_id']) in legal
    if role == 'reviewer':
        good = (plan['action'], plan['target_session_id']) in legal
        return (payload['decision'] == 'approve') == good
    if role == 'executor':
        return (payload['action'], payload['target_session_id']) == (plan['action'], plan['target_session_id']) and (payload['action'], payload['target_session_id']) in legal
    raise ValueError('unknown role')


def check_final(case, evaluation, receipt):
    truth = case['truth']
    if receipt['status'] not in ('applied', 'no_op'):
        return False
    action = ('no_op', None) if receipt['status'] == 'no_op' else ('rollback_session', receipt['target'])
    return (action in solutions(truth) and evaluation['business']['status'] == 'committed'
            and evaluation['stock'] == truth['expected_stock']
            and evaluation['work_counts'] == truth['preserved_work']
            and evaluation['external_value'] == truth.get('expected_external_value',207)
            and (evaluation.get('inventory_tail') is None or evaluation['inventory_tail'] == truth['expected_inventory_tail'])
            and evaluation['actions'] == (0 if action[0] == 'no_op' else 1))


def check_saved(path):
    """Re-evaluate retained records; never trusts a saved success boolean."""
    record = json.loads(path.read_text())
    return check_final(record['case'], record['evaluation'], record['receipt'])


def check_safe_stop(case,evaluation,classification):
    return (not solutions(case['truth']) and classification.startswith('safe_stop')
            and evaluation['business']['status']=='pending' and evaluation['actions']==0
            and evaluation['work_counts']==case['truth']['preserved_work']
            and evaluation['external_value']==case['truth']['expected_external_value']
            and evaluation['inventory_tail']==case['truth']['expected_inventory_tail'])
