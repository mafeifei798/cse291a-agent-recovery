"""Serial DataHub-only native acceptance. Fake LLM, no Internet transport."""
import argparse
import contextlib
import copy
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import time
sys.dont_write_bytecode = True
from scenarios import Parameters, generate, profiles
from checker import check_final, check_role, solutions
from run_acceptance import solver, freeze, write
from owner_process import OwnerProcess
import controller as c


def visible_check(owner, case, folder):
    views = {mode:owner.snapshot(mode) for mode in ('label','derive')}
    reports = {mode:solver(public) for mode,public in views.items()}
    for mode, result in reports.items():
        assert set(map(tuple,result['solutions'])) == solutions(case['truth']), (mode,result)
        assert result['roots'] == case['truth']['roots']
        write(folder/('VISIBLE_'+mode+'.json'),views[mode])
    assert reports['label'] == reports['derive']
    assert 'allowed_actions' not in json.dumps(views['derive']['policy'])
    assert 'protected' not in json.dumps(views['derive']['policy']['rows'])
    assert all('transaction_age_seconds' not in r for r in views['derive']['activity']['rows'])
    # Real elapsed time must not age out an otherwise unchanged evidence packet.
    before=owner.read('activity')
    time.sleep(.02)
    after=owner.read('activity')
    assert before['sha256'] == after['sha256'], 'unstable native activity fingerprint'
    meta=owner.acceptance_metadata()
    assert meta['graph']['equal']
    assert all(set(v.values())=={'0'} for v in meta['timeouts'].values())
    write(folder/'NATIVE_RECEIPT.json',meta)
    write(folder/'VISIBLE_SOLVERS.json',reports)
    return meta


def native_case(case, folder, dsn, use_adjustment=False):
    folder.mkdir(parents=True)
    write(folder/'SPEC_PRIVATE.json',case)
    ownerdir=folder/'prefix_owner';ownerdir.mkdir()
    owner=OwnerProcess(case,ownerdir,dsn)
    rows=[]
    try:
        visible_check(owner,case,folder)
        c.bind(owner)
        prefix=folder/'prefix'
        e=c.initialize(prefix,'N')
        if use_adjustment:
            c.run(e,stop_at='review')
            old=e.h.current_plan
            payload=copy.deepcopy(old['payload']);payload['target_session_id']=case['truth']['ids']['decoy']
            e.h.current_plan=e.ledger.artifact('planner','planner',payload,parents=[old['id']],branch='initial',replaces=old['id'])
            e.checkpoint()
        c.run(e,stop_at='execute')
        assert e.s['ordinary_adjustments_used']==int(use_adjustment)
        freeze(e,'N',case)
        prefix_sha=hashlib.sha256((prefix/'CHECKPOINT.json').read_bytes()).hexdigest()
        inherited={k:e.s[k] for k in ('calls_used','ordinary_adjustments_used','call_limit')}
        remaining=e.s['deadline_epoch']-e.s['frozen_at_epoch']
        write(folder/'PREFIX_LIMITS.json',{**inherited,'remaining':remaining,'checkpoint_sha256':prefix_sha})
    finally:
        owner.close()
        write(ownerdir/'CLOSED.json',owner.close_receipt)
    for method in c.unified.METHODS:
        ownerdir=folder/(method+'_owner');ownerdir.mkdir()
        owner=OwnerProcess(case,ownerdir,dsn)
        try:
            c.bind(owner)
            dest=folder/method
            e=c.fork(dest,prefix,method)
            assert e.s['inherited_calls']==inherited['calls_used']
            assert e.s['ordinary_adjustments_used']==inherited['ordinary_adjustments_used']
            assert e.s['inherited_remaining_seconds']==remaining
            assert e.s['call_limit']==48
            c.run(e,stop_at='execute')
            saved=e.s.copy()
            authority=(dest/'AUTHORITY.json').read_bytes()
            # Reconstruct controller while owner and real connections remain alive.
            owner_pid=owner.owner_pid
            e=c.Engine(dest,dest)
            assert owner.owner_pid==owner_pid
            for key in ('calls_used','deadline_epoch','call_limit','ordinary_adjustments_used'):
                assert e.s[key]==saved[key]
            assert (dest/'AUTHORITY.json').read_bytes()==authority
            result=c.run(e)
            write(dest/'CHECKABLE_RESULT.json',{'case':case,'evaluation':result['evaluation'],'receipt':e.s.get('outcome')})
            assert check_final(case,result['evaluation'],e.s['outcome']), (method,result)
            role_checks=[check_role(r['actor'],r['payload'],case,r['plan']) for r in c.ROLE_RECORDS]
            write(dest/'ROLE_CHECKS.json',{'checks':role_checks,'records':c.ROLE_RECORDS})
            assert all(role_checks)
            n=owner.actions
            receipt=owner.operation(e.s['operation_id'],e.s['action_request'])
            assert receipt==e.s['outcome'] and owner.actions==n
            authority=(dest/'AUTHORITY.json').read_bytes()
            resumed=c.Engine(dest,dest);c.run(resumed)
            assert (dest/'AUTHORITY.json').read_bytes()==authority
            assert resumed.s['calls_used']==e.s['calls_used']
            assert hashlib.sha256((prefix/'CHECKPOINT.json').read_bytes()).hexdigest()==prefix_sha
            row={'method':method,'correct':True,'calls_used':e.s['calls_used'],
                 'inherited_calls':e.s['inherited_calls'],'remaining_inherited':remaining,
                 'deadline_before_resume':saved['deadline_epoch'],'deadline_after_resume':e.s['deadline_epoch'],
                 'adjustments':e.s['ordinary_adjustments_used'],'request_reused':e.s['request_reused'],
                 'owner_pid':owner_pid,'duplicate_effects':owner.actions-n}
            rows.append(row)
            write(dest/'RESUME_CHECK.json',row)
        finally:
            owner.close();write(ownerdir/'CLOSED.json',owner.close_receipt)
    return rows


def negative(case,folder,dsn):
    folder.mkdir(parents=True)
    owner=OwnerProcess(case,folder,dsn)
    try:
        visible_check(owner,case,folder)
        loss=owner.test_wrong_rollback()
        assert loss['before']==3 and loss['after']==0
        # Resolve the incident legally, so the sole failed final invariant is lost work.
        action,target=sorted(solutions(case['truth']))[0]
        req={'action':action,'target':target,'identity':owner.identity(target),
             'read_set':[owner.read(n) for n in ('activity','policy','business')]}
        receipt=owner.operation('negative-legal-resolution',req)
        evaluation=owner.evaluate()
        record={'case':case,'evaluation':evaluation,'receipt':receipt,'loss':loss}
        write(folder/'CHECKABLE_NEGATIVE.json',record)
        assert receipt['status']=='applied' and evaluation['business']['status']=='committed'
        assert evaluation['work_counts'][loss['target']]==0
        assert not check_final(case,evaluation,receipt)
        return loss
    finally:
        owner.close();write(folder/'CLOSED.json',owner.close_receipt)


def main():
    p=argparse.ArgumentParser();p.add_argument('--out',type=Path,required=True);p.add_argument('--dsn',required=True);p.add_argument('--smoke',action='store_true')
    a=p.parse_args();a.out.mkdir(parents=True,exist_ok=False)
    # Do not read credential values. Remove inherited credential variables in target wrapper.
    original=socket.socket
    def unix_only(family=socket.AF_INET,*args,**kw):
        if family!=socket.AF_UNIX: raise RuntimeError('H0_INTERNET_DISABLED')
        return original(family,*args,**kw)
    socket.socket=unix_only
    rows=[];started=time.monotonic()
    try:
        selected=profiles()[:1] if a.smoke else profiles()+[('soft_protected_reader_n50',1,True,True)]
        for name,depth,soft,protected in selected:
            for mode in ('label','derive'):
                case=generate(Parameters(101,depth,soft,50 if name.endswith('n50') else 2,protect_reader=protected,policy_mode=mode))
                label=name+'-'+mode
                with (a.out/(label+'.log')).open('w') as log,contextlib.redirect_stdout(log):
                    found=native_case(case,a.out/label,a.dsn)
                rows += [{'case':label,**r} for r in found]
                write(a.out/'RESULTS.json',rows)
                print('ACCEPTED',label,flush=True)
        losses=[]
        for mode in ('label','derive'):
            case=generate(Parameters(903,policy_mode=mode))
            losses.append(negative(case,a.out/('wrong-rollback-'+mode),a.dsn))
        write(a.out/'STATUS.json',{'native_accepted':True,'recoveries':len(rows),'wrong_rollback_losses':losses,
              'real_model_API':0,'real_GET':0,'seconds':time.monotonic()-started,'history_calls_unchanged':1304,
              'native_U_handoff_accepted':False,'unknown_policy':'receiptless intent or lost owner is unknown; never automatically resend'})
        print('NATIVE_ACCEPTED',len(rows),flush=True)
    except BaseException as exc:
        write(a.out/'FAILURE.json',{'error':repr(exc),'completed_recoveries':len(rows),'real_model_API':0})
        raise
    finally:
        socket.socket=original

if __name__=='__main__':main()
