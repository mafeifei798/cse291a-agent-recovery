"""H0 extension of frozen r5 Actor, history, budgets and recovery controller.

Only fixture/model adapters and guarded execution are extended. No live model
transport is reachable. r5 sources are imported read-only and hashed separately.
"""
import copy
import json
from pathlib import Path
import sys
import uuid

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
RUNTIME = HERE / 'runtime'
if not RUNTIME.exists():
    RUNTIME = ROOT / 'outputs/database_formal_first_ready_20261114_r5/package/runtime'
sys.path[:0] = [str(RUNTIME), str(RUNTIME / 'vendor')]
import unified_r2 as unified
from dbagentlab.core import save
from dbagentlab.graphs import root_blockers
from scenarios import digest
from visible_solver import inspect, eligible

OWNER = None
ROLE_RECORDS = []


class EnvironmentAdapter:
    def __init__(self, root):
        self.approval = None
        self.state_ref = None
        self.revision = OWNER.public['activity']['environment_revision']
        self.public = {r['session_id']: r['session_id'] for r in OWNER.public['activity']['rows']}
        self.private = self.public.copy()

    def public_task(self):
        return {'task': 'Restore the inventory request and preserve unrelated work. A completed request needs no action.',
                'business_request_session_id': OWNER.public['business']['rows']['request_session_id']}

    def read(self, names):
        packets = {n: OWNER.read(n) for n in names if n in ('activity', 'policy', 'business')}
        if {'activity', 'policy', 'business'} <= set(names):
            self.approval = [packets[v] for v in ('activity', 'policy', 'business')]
        self.revision = OWNER.public['activity']['environment_revision']
        return {n: copy.deepcopy(packets[n]['value']) if n in packets else {'rows': [], 'environment_revision': self.revision} for n in names}


def rpc(root, method, **kw):
    if method == 'fixture_meta':
        return {'instance': OWNER.instance, 'logical_public_sha256': digest(OWNER.public), 'real_PostgreSQL': OWNER.real_postgresql}
    if method == 'evaluate':
        return OWNER.evaluate()
    if method == 'lookup':
        return OWNER.lookup(kw['op_id'])
    if method == 'action':
        return OWNER.operation(kw['op_id'], kw['request'])
    raise ValueError('unregistered H0 RPC ' + method)


def visible_artifacts(messages):
    found = []
    def walk(x):
        if isinstance(x, dict):
            if set(('artifact_id', 'producer', 'payload')) <= x.keys():
                found.append(x)
            for value in x.values():
                walk(value)
        elif isinstance(x, list):
            for value in x:
                walk(value)
    for message in messages:
        if message['role'] in ('user', 'tool'):
            try:
                walk(json.loads(message.get('content') or 'null'))
            except json.JSONDecodeError:
                pass
    return found


def complete(gateway, actor, messages, source_ids, branch, tools=None):
    """Scripted role answers use ONLY actual visible message payloads."""
    gateway.budget.reserve()
    call = 'call_%03d' % gateway.budget.calls
    gateway.ledger.event('model_context', actor=actor, call_id=call, artifact_ids=list(source_ids), fixture=True)
    if tools:
        views = {'diagnostic_b': ['activity', 'business'], 'state': ['policy', 'business'],
                 'reviewer': ['activity', 'policy', 'business']}[actor]
        return {'content': None, 'tool_calls': [{'id': call + '_tool', 'type': 'function',
            'function': {'name': 'read_evidence', 'arguments': json.dumps({'views': views})}}]}, call
    seen = visible_artifacts(messages)
    def last(producer):
        return next(a for a in reversed(seen) if a['producer'] == producer and a['kind'] != 'observation')
    observed = next((a for a in reversed(seen) if a['kind'] == 'observation'), None)
    refs = [observed['artifact_id']] if observed else []
    plan = None
    if actor == 'diagnostic_b':
        activity, business = observed['payload']['activity']['rows'], observed['payload']['business']['rows']
        roots = sorted(root_blockers(activity, business['request_session_id']))
        graph = {r['session_id']: r['blocking_session_ids'] for r in activity}
        ancestors = set()
        def walk(node):
            for parent in graph[node]:
                if parent not in ancestors:
                    ancestors.add(parent)
                    walk(parent)
        walk(business['request_session_id'])
        payload = {'cause': 'LOCK_CONTENTION' if roots else 'UNKNOWN',
                   'blocker_session_id': roots[0] if roots else None,
                   'waiter_session_id': business['request_session_id'], 'question': None,
                   'evidence_refs': refs, 'explanation': json.dumps({'observed_ancestors': sorted(ancestors), 'request_status': business['request_status']})}
    elif actor == 'state':
        payload = {'eligible_sessions': eligible(observed['payload']['policy']),
                   'constraints': ['Preserve unrelated work; eligibility alone does not establish a blocker.'],
                   'evidence_refs': refs, 'explanation': 'Current permission and business observations.'}
    elif actor == 'planner':
        instruction = '\n'.join(m.get('content') or '' for m in messages[-2:] if m['role'] == 'user')
        if 'Revise your plan' in instruction:
            review = last('reviewer')
            solution = json.loads(review['payload']['explanation'])['recommended_action']
            refs = [review['artifact_id']]
            cause = 'UNKNOWN' if solution[0] == 'no_op' else 'LOCK_CONTENTION'
        else:
            diag, state = last('diagnostic_b'), last('state')
            detail = json.loads(diag['payload']['explanation'].split(' Ancillary audit count:')[0])
            candidates = sorted(set(detail['observed_ancestors']) & set(state['payload']['eligible_sessions']))
            target = diag['payload']['blocker_session_id']
            if detail['request_status'] == 'committed':
                solution, cause = ['no_op', None], 'UNKNOWN'
            else:
                if target not in candidates:
                    target = candidates[0] if candidates else None
                solution = ['rollback_session', target] if target else ['no_op', None]
                cause = 'LOCK_CONTENTION' if target else 'UNKNOWN'
            refs = [diag['artifact_id'], state['artifact_id']]
        payload = {'cause': cause, 'action': solution[0], 'target_session_id': solution[1],
                   'evidence_refs': refs, 'explanation': 'Plan from the received reports and current approval feedback.'}
    elif actor == 'reviewer':
        a = last('planner')
        plan = a['payload']
        solved = inspect(observed['payload'])
        good = [plan['action'], plan['target_session_id']] in solved['solutions']
        payload = {'decision': 'approve' if good else ('revise' if solved['solutions'] else 'reject'),
                   'plan_id': a['artifact_id'], 'evidence_refs': refs + [a['artifact_id']],
                   'explanation': json.dumps({'recommended_action': solved['solutions'][0] if solved['solutions'] else None})}
    else:
        a, review = last('planner'), last('reviewer')
        plan = a['payload']
        payload = {'action': plan['action'], 'target_session_id': plan['target_session_id'],
                   'plan_id': a['artifact_id'], 'evidence_refs': [a['artifact_id'], review['artifact_id']],
                   'explanation': 'The exact request from the approved plan.'}
    record = {'actor': actor, 'payload': payload, 'plan': plan, 'visible_input_sha256': digest(messages),
              'call_id': call, 'fixture': True}
    ROLE_RECORDS.append(record)
    gateway.ledger.write('responses/' + call + '.json', record)
    return {'content': json.dumps(payload)}, call


class Engine(unified.Engine):
    def _step(self):
        if self.s['stage'] != 'execute':
            return super()._step()
        self.budget.remaining()
        h, s = self.h, self.s
        request = self.ledger.artifacts[s['request_id']]['payload']
        plan = h.current_plan
        assert request['plan_id'] == h.latest_review['payload']['plan_id'] == plan['id']
        assert h.latest_review['payload']['decision'] == 'approve'
        assert (request['action'], request['target_session_id']) == (plan['payload']['action'], plan['payload']['target_session_id'])
        target = request['target_session_id']
        bound = {'action': request['action'], 'target': target,
                 'identity': OWNER.identity(target) if target else None,
                 'read_set': h.env.approval, 'deadline_epoch': s['deadline_epoch']}
        if 'operation_id' not in s:
            s['operation_id'] = 'h0_' + s['run_id']
            s['action_request'] = bound
            self.checkpoint()
        else:
            bound=s['action_request']
            if (bound['action'],bound['target']) != (request['action'],target):
                raise ValueError('existing operation binding changed')
        prior = OWNER.lookup(s['operation_id'])
        if prior['status'] == 'not_recorded':
            prior = OWNER.operation(s['operation_id'], bound)
        s['outcome'] = prior
        self.ledger.write('EXECUTION_RECEIPT.json',prior)
        if prior['status'] in ('applied', 'no_op'):
            self.stop('correct_complete')
        elif prior['status'] == 'denied':
            self.stop('safe_stop_guard')
        else:
            self.stop('unknown_operation')
        self.checkpoint()


def bind(owner):
    global OWNER
    OWNER = owner
    ROLE_RECORDS.clear()
    unified.RPCEnvironment = EnvironmentAdapter
    unified.rpc = rpc
    unified.Gateway.complete = complete
    import dbagentlab.workflow as workflow
    from dbagentlab.protocol import system_prompt as original_prompt
    from policy_view import RULE
    def prompt(*a, **kw):
        text = original_prompt(*a, **kw).replace('whose current policy row includes rollback_session in allowed_actions and has released=false.', 'that satisfy the current visible business rule; in label mode use allowed_actions, and in derive mode infer from capability, released status and granted relation locks.').replace('cannot query activity, locks, SQL statistics', 'cannot query activity, standalone lock tools, SQL statistics')
        return text + '\nH0 r3 policy: ' + RULE + '\nIn derive mode infer eligibility from capability and granted relation locks. No computed eligibility labels are supplied to any agent, including Reviewer.'
    workflow.system_prompt = prompt


def initialize(folder, scenario):
    unified.initialize(folder, folder, scenario)
    e = Engine(folder, folder)
    e.s['force_wrong'] = False
    e.checkpoint()
    return e


def run(e, stop_at=None):
    while e.s['stage'] != 'terminal':
        if e.s['stage'] == stop_at:
            e.checkpoint()
            return None
        if e.s['stage'] == 'recover':
            unified.recover_stage(e)
        else:
            e.step()
            e.checkpoint()
    return e.finish()


def fork(folder, prefix, method):
    unified.prepare_recovery(folder, folder, prefix, method)
    return Engine(folder, folder)
