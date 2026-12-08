"""Frozen policy presentation; derive mode carries no eligibility labels.

Protection is a project rule, not a PostgreSQL write detector. Session capability
is controller metadata; relation locks are explicitly source-labelled.
"""
import copy
RULE_ID = 'managed-maintenance-without-work-rowexclusive-v1'
RULE = ('Only maintenance-capable managed sessions may be rolled back. A released '
        'session or a session holding a granted RowExclusiveLock on the work table '
        'must not be rolled back. Eligibility does not imply relevance to the incident.')
LOCK_SCOPE = 'owned sessions; scenario inventory/work/decoy tables; relation locks only'

def render(case, activity, locks, mode, source, revoked=(), policy_epoch=1):
    ids = case['truth']['ids']
    maintenance = {ids[x] for x in ('root','decoy','protected','ddl') if x in ids}
    rows = [{'session_id': r['session_id'], 'released': r['released'],
             'capability': ('revoked' if r['session_id'] in revoked else ('maintenance' if r['session_id'] in maintenance else 'business'))}
            for r in activity]
    locks = sorted(copy.deepcopy(locks), key=lambda x: (x['session_id'],x['relation'],x['mode'],x['granted']))
    base = {'mode': mode, 'policy_epoch': policy_epoch, 'rule_id': RULE_ID, 'rule': RULE, 'rows': rows,
            'lock_scope': LOCK_SCOPE, 'lock_source': source, 'capability_source': 'fixture controller',
            'environment_revision': case['public']['policy']['environment_revision']}
    if mode == 'derive':
        base['relation_locks'] = locks
    else:
        protected = {r['session_id'] for r in locks if r['relation']=='work' and r['mode']=='RowExclusiveLock' and r['granted']}
        for r in rows:
            r['protected'] = r['session_id'] in protected
            r['allowed_actions'] = ['rollback_session'] if r['capability']=='maintenance' and not r['released'] and not r['protected'] else []
    return base
