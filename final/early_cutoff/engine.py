"""In-place recovery with review-bound transaction evidence."""
import copy
import json
import time
from pathlib import Path
import sys

BASE = Path(__file__).resolve().parents[1] / 'workflow' / 'h0'
sys.path.insert(0, str(BASE))
from seal import publish, load
import controller as c
from logical_owner import LogicalOwner
from scenarios import digest

VIEWS = ('activity', 'business', 'policy')
FIELDS = ('cause', 'blocker_session_id', 'waiter_session_id')


def identity(instance, row):
    return dict(instance=instance, session=row['session_id'], pid=row['pid'],
                epoch=row['epoch'], xact_start=row['xact_start'])


class TransactionIdentity:
    def identity(self, target):
        row = next(r for r in self.public['activity']['rows'] if r['session_id'] == target)
        return identity(self.instance, row)


class FixtureOwner(TransactionIdentity, LogicalOwner):
    pass


class Engine(c.Engine):
    def accept_review(self, review):
        accepted = super().accept_review(review)
        if accepted and review['payload']['decision'] == 'approve':
            plan = self.h.current_plan
            packets = copy.deepcopy(self.env.approval)
            views = {p['view']: p['value'] for p in packets}
            if len(packets) != 3 or set(views) != set(VIEWS) or any(
                    digest(p['value']) != p['sha256'] for p in packets):
                raise ValueError('incomplete reviewer observation')
            target = plan['payload']['target_session_id']
            rows = views['activity']['rows']
            txn = identity(c.OWNER.instance, next(r for r in rows if r['session_id'] == target)) if target else None
            self.s['frozen_approval'] = dict(review=review['id'], plan=plan['id'],
                action=plan['payload']['action'], target=target, identity=txn, read_set=packets,
                instance=c.OWNER.instance)
            s=self.s
            s['approval_sha256']=publish(self.directory,dict(latest_review=review,current_plan=plan,
                approval=packets,instance=c.OWNER.instance,binding=s['frozen_approval']))
        return accepted

    def _step(self):
        if self.s['stage'] == 'review':
            self.env.approval = None
        if self.s['stage'] != 'execute':
            return super()._step()
        self.budget.remaining()
        s = self.s
        a = load(self.directory/'approved'/(s['approval_sha256']+'.json'))['binding']
        if a != s['frozen_approval']:
            raise ValueError('checkpoint differs from sealed approval')
        req = self.ledger.artifacts[s['request_id']]
        p = req['payload']
        if (a['review'] != self.h.latest_review['id'] or a['review'] not in req['parents']
                or a['plan'] != self.h.current_plan['id'] or p['plan_id'] != a['plan']
                or (p['action'], p['target_session_id']) != (a['action'], a['target'])
                or c.OWNER.instance != a['instance']):
            raise ValueError('approval lineage mismatch')
        bound = {k:copy.deepcopy(a[k]) for k in ('action','target','identity','read_set')}
        bound['deadline_epoch'] = s['deadline_epoch']
        op = s.setdefault('operation_id','h0_'+s['run_id'])
        if s.setdefault('action_request',bound) != bound:
            raise ValueError('operation binding changed')
        self.checkpoint()
        receipt = c.OWNER.operation(op,bound)
        s['outcome'] = receipt
        self.ledger.write('EXECUTION_RECEIPT.json',receipt)
        self.stop({'denied':'safe_stop_guard','applied':'correct_complete',
                   'no_op':'correct_complete'}.get(receipt['status'],'unknown_operation'))
        self.checkpoint()


def recover(e, method, verify):
    """verify is the metered verifier adapter, returning its structured verdict."""
    if e.s['stage'] != 'execute' or method not in ('EARLY','EARLY+V','CUTOFF'):
        raise ValueError('unsupported recovery boundary')
    s,h = e.s,e.h
    old_diag = h.reports['diagnostic_b']['payload']
    s.update(method='CUTOFF' if method=='CUTOFF' else 'CONSERVATIVE',
             inherited_calls=e.budget.calls, old_contract=c.unified.contract(h.current_plan['payload']),
             old_request=e.ledger.artifacts[s['request_id']], old_plan_id=h.current_plan['id'])
    c.unified.recover_stage(e)
    c.run(e,stop_at='plan')
    if method=='CUTOFF':
        return 'replan'
    new_diag=h.reports['diagnostic_b']['payload']
    record={}
    s['reuse_check']=record
    start=time.perf_counter_ns()
    fields_equal=all(old_diag[k]==new_diag[k] for k in FIELDS)
    record.update(field_compare_ns=time.perf_counter_ns()-start,fields_equal=fields_equal)
    if not fields_equal:
        return 'changed_diagnosis'
    a=s['frozen_approval']
    start=time.perf_counter_ns()
    reads_match=all(c.OWNER.read(p['view'])['sha256']==p['sha256'] for p in a['read_set'])
    record.update(read_check_ns=time.perf_counter_ns()-start,reads_match=reads_match,
                  binding_bytes=len(json.dumps(a,sort_keys=True,ensure_ascii=False).encode()))
    if not reads_match:
        return 'changed_read_set'
    start=time.perf_counter_ns()
    identity_matches=(a['instance']==c.OWNER.instance and
                      (not a['target'] or a['identity']==c.OWNER.identity(a['target'])))
    record.update(identity_check_ns=time.perf_counter_ns()-start,identity_matches=bool(identity_matches))
    if not identity_matches:
        return 'changed_identity'
    calls=e.budget.calls
    verdict=verify(e,h.current_plan)
    if e.budget.calls != calls+1:
        raise ValueError('verifier metering mismatch')
    if method=='EARLY+V' and verdict!='accept':
        return 'verifier_fallback'
    e.ledger.event('approval_reused',approval=a['review'],plan=a['plan'],request=s['request_id'])
    s['stage']='execute'
    e.checkpoint()
    return 'admitted'


from native_owner import NativeOwner


class InPlacePostgresOwner(TransactionIdentity, NativeOwner):
    """Keep PostgreSQL's transaction start time in the final identity check."""
