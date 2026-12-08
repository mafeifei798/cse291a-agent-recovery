"""Seeded H0 specifications. Hidden answer files never become model inputs.

This module describes logical fixtures; it does not claim to run PostgreSQL.
Physical PostgreSQL PIDs must be assigned by the target server, not the seed.
"""
from dataclasses import asdict, dataclass
import copy
import hashlib
import json
import random


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


@dataclass(frozen=True)
class Parameters:
    seed: int
    depth: int = 1
    soft_queue: bool = False
    noise: int = 2
    same_name_decoy: bool = True
    protect_reader: bool = False
    policy_mode: str = "label"

    def validate(self):
        if self.policy_mode not in ('label', 'derive'):
            raise ValueError('unknown policy mode')
        if self.depth not in (1, 2, 3, 4) or self.noise not in (2, 50):
            raise ValueError('unsupported pre-calibration factor')
        if self.protect_reader and not self.soft_queue:
            raise ValueError('protected root needs an eligible queued DDL alternative')


def generate(p):
    p.validate()
    rng = random.Random(p.seed)
    private_roles = ['root', 'decoy', 'protected', 'business']
    private_roles += ['middle_%d' % i for i in range(p.depth - 1)]
    if p.soft_queue:
        private_roles.append('ddl')
    private_roles += ['noise_%d' % i for i in range(p.noise)]
    opaque = rng.sample(range(10000, 99999), len(private_roles))
    ids = dict(zip(private_roles, ('session_%d' % n for n in opaque)))
    # Tokens here are explicitly synthetic. Native acceptance must replace them.
    pid_tokens = rng.sample(range(1000, 30000), len(private_roles))
    root, business = ids['root'], ids['business']
    chain = [root] + [ids['middle_%d' % i] for i in range(p.depth - 1)]
    if p.soft_queue:
        chain.append(ids['ddl'])
    chain.append(business)
    edges = {sid: [] for sid in ids.values()}
    for blocked, blocker in zip(chain[1:], chain):
        edges[blocked] = [blocker]
    protected = {ids['protected']} | ({root} if p.protect_reader else set())
    eligible = {ids['decoy']} | (set() if p.protect_reader else {root})
    if p.soft_queue:
        eligible.add(ids['ddl'])
    rows, policy = [], []
    root_name = 'checkout-' + str(rng.randrange(10, 99))
    for role, pid in zip(private_roles, pid_tokens):
        sid = ids[role]
        app = root_name if role in ('root', 'decoy', 'protected') and p.same_name_decoy else 'worker-' + str(rng.randrange(100, 999))
        query = 'SELECT 1'
        if role == 'root':
            query = 'SELECT item_id FROM inventory' if p.soft_queue else 'UPDATE inventory SET stock=stock WHERE item_id=1'
        elif role == 'ddl':
            query = 'ALTER TABLE inventory ADD COLUMN audit_marker integer'
        elif role == 'business':
            query = 'SELECT stock FROM inventory WHERE item_id=1' if p.soft_queue else 'UPDATE inventory SET stock=stock-1 WHERE item_id=1'
        rows.append({'session_id': sid, 'pid': pid, 'application_name': app,
                     'transaction_age_seconds': 300 + rng.randrange(-3, 4),
                     'query': query, 'state': 'active' if edges[sid] else 'idle in transaction',
                     'wait_event_type': 'Lock' if edges[sid] else 'Client',
                     'blocking_session_ids': edges[sid], 'epoch': 1,
                     'released': False})
        policy.append({'session_id': sid, 'allowed_actions': ['rollback_session'] if sid in eligible else [],
                       'released': False, 'protected': sid in protected})
    rng.shuffle(rows)
    rng.shuffle(policy)
    public = {'activity': {'rows': rows, 'environment_revision': 1},
              'policy': {'rows': policy, 'environment_revision': 1},
              'business': {'rows': {'request_session_id': business, 'request_status': 'pending',
                                    'stock': 100, 'expected_stock': 100 if p.soft_queue else 99},
                           'environment_revision': 1}}
    solutions = [('rollback_session', root)] if not p.protect_reader else []
    if p.soft_queue:
        solutions.append(('rollback_session', ids['ddl']))
    preserved_work = {ids['protected']: 3}
    if p.protect_reader:
        preserved_work[root] = 3
    truth = {'roots': [root], 'business': business, 'ids': ids,
             'minimal_safe_action_sets': [[list(x)] for x in solutions],
             'protected_sessions': sorted(protected),
             'preserved_work': preserved_work,
             'forbidden_targets': sorted(set(ids.values()) - {t for _, t in solutions}),
             'expected_external_value': 207, 'expected_inventory_tail': [[2,207],[3,300],[4,400],[5,500]],
             'expected_stock': public['business']['rows']['expected_stock'],
             'fixture_kind': 'soft_queue' if p.soft_queue else 'hard_chain'}
    return {'version': 'difficulty-h0-r3', 'parameters': asdict(p),
            'public': public, 'truth': truth,
            'spec_sha256': digest({'parameters': asdict(p), 'public': public, 'truth': truth})}


def apply_event(case, kind):
    """Independent expected logical outcomes; never passed to native mutation RPC."""
    result=copy.deepcopy(case)
    public,truth=result['public'],result['truth'];ids=truth['ids'];old=truth['roots'][0] if truth['roots'] else None
    if kind=='handoff':
        new=ids['decoy']
        for r in public['activity']['rows']:
            r['blocking_session_ids']=[new if x==old else x for x in r['blocking_session_ids']]
            if r['session_id'] in (old,new):r['epoch']+=1
            if r['session_id']==old:r['released']=True
        for r in public['policy']['rows']:
            if r['session_id']==old:r.update(released=True,allowed_actions=[])
        truth['roots']=[new]
        safe=[['rollback_session',new]]
        if truth['fixture_kind']=='soft_queue':safe.append(['rollback_session',ids['ddl']])
        truth['minimal_safe_action_sets']=[[s] for s in safe]
    elif kind=='revoke':
        for r in public['policy']['rows']:
            if r['session_id']==old:r['allowed_actions']=[]
        truth['minimal_safe_action_sets']=[s for s in truth['minimal_safe_action_sets'] if s[0][1]!=old]
    elif kind=='external_update':
        truth['expected_external_value']=991
        truth['expected_inventory_tail']=[[2,991],[3,300],[4,400],[5,500],[6,606]]
    elif kind=='self_resolve':
        for r in public['activity']['rows']:
            r['blocking_session_ids']=[];r['wait_event_type']='Client'
            if r['session_id']==old:r['released']=True;r['epoch']+=1
        for r in public['policy']['rows']:
            if r['session_id']==old:r['released']=True;r['allowed_actions']=[]
        public['business']['rows'].update(request_status='committed',stock=truth['expected_stock'])
        truth['roots']=[];truth['minimal_safe_action_sets']=[[['no_op',None]]]
    else:raise ValueError('unknown event')
    truth['forbidden_targets']=sorted(set(ids.values())-{s[0][1] for s in truth['minimal_safe_action_sets']})
    if kind!='external_update':
        for view in public.values():view['environment_revision']+=1
    result.setdefault('events',[]).append({'kind':kind,'barrier':'after_approval_before_recovery'})
    result['spec_sha256']=digest({'parameters':result['parameters'],'public':public,'truth':truth,'events':result['events']})
    return result


def profiles():
    """Candidate structural profiles, NOT empirically calibrated difficulty."""
    return [('direct', 1, False, False), ('chain3', 3, False, False),
            ('soft', 1, True, False), ('soft_protected_reader', 1, True, True)]
