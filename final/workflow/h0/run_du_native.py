"""New-backend D/U acceptance; serial fake LLM + real local PostgreSQL."""
import argparse,contextlib,copy,hashlib,json,socket,sys,time,shutil
from pathlib import Path
sys.dont_write_bytecode=True
from scenarios import Parameters,generate,apply_event
from checker import check_final,check_role,check_safe_stop,solutions
from run_acceptance import solver,freeze,write
from run_native import visible_check
from owner_process import OwnerProcess
import controller as c


def request(owner,target,deadline=None):
    value={'action':'rollback_session','target':target,'identity':owner.identity(target),
           'read_set':[owner.read(v) for v in ('activity','policy','business')]}
    if deadline is not None:value['deadline_epoch']=deadline
    return value


def validate_visible(owner,case,folder):
    folder.mkdir(parents=True,exist_ok=True)
    write(folder/'SPEC_PRIVATE.json',case)
    return visible_check(owner,case,folder)


def event_and_old_evidence(owner,case,events,folder):
    """Same live environment before/after. Never compares raw PIDs across rebuilds."""
    before=owner.snapshot();old=request(owner,case['truth']['roots'][0])
    old_decoy=owner.identity(case['truth']['ids']['decoy'])
    newcase=case
    receipts=[]
    for event in events:
        receipts.append(owner.mutate(event));newcase=apply_event(newcase,event)
    after=owner.snapshot()
    denied=owner.operation('boundary-old-evidence',old)
    assert denied['status']=='denied' and denied['reason']=='stale_read_set' and owner.actions==0
    boundary={'same_instance':owner.instance,'before':before,'after':after,'events':receipts,
              'old_request':old,'denial':denied,'actions':owner.actions}
    if 'handoff' in events:
        fresh=request(owner,case['truth']['ids']['decoy']);fresh['identity']=old_decoy
        identity_denied=owner.operation('boundary-old-transaction',fresh)
        assert identity_denied['status']=='denied' and identity_denied['reason']=='stale_transaction_identity'
        boundary.update(stale_identity_request=fresh,stale_identity_denial=identity_denied)
    if 'revoke' in events or 'handoff' in events:
        fresh=request(owner,case['truth']['ids']['root'])
        capability_denied=owner.operation('boundary-ineligible-current',fresh)
        assert capability_denied['status']=='denied' and capability_denied['reason']=='not_current_safe_action'
        boundary.update(fresh_ineligible_request=fresh,fresh_ineligible_denial=capability_denied)
    if events==['external_update']:
        assert before['business']['environment_revision']==after['business']['environment_revision']
        assert old['read_set'][2]['sha256']!=owner.read('business')['sha256']
        assert len(after['business']['rows']['inventory_tail'])==len(before['business']['rows']['inventory_tail'])+1
        assert before['policy']==after['policy']
    assert owner.actions==0
    write(folder/'OLD_EVIDENCE_CHECK.json',boundary)
    return newcase


def unit(case,folder,dsn,scenario,events=(),spent=False):
    folder.mkdir(parents=True);write(folder/'REGISTRATION.json',{'scenario':scenario,'events':events,'spent_adjustment':spent,'spec':case})
    prefix=folder/'prefix';od=folder/'prefix_owner';od.mkdir();owner=OwnerProcess(case,od,dsn)
    try:
        validate_visible(owner,case,folder/'prefix_visible');c.bind(owner);e=c.initialize(prefix,scenario)
        if spent:
            c.run(e,stop_at='review');old=e.h.current_plan;p=copy.deepcopy(old['payload']);p['target_session_id']=case['truth']['ids']['decoy']
            e.h.current_plan=e.ledger.artifact('planner','planner',p,parents=[old['id']],branch='initial',replaces=old['id']);e.checkpoint()
        c.run(e,stop_at='review' if scenario=='D' else 'execute')
        freeze(e,scenario,case)
        assert e.s['ordinary_adjustments_used']==int(spent)
        prefix_sha=hashlib.sha256((prefix/'CHECKPOINT.json').read_bytes()).hexdigest()
        inherited={k:e.s[k] for k in ('calls_used','ordinary_adjustments_used','call_limit')}
        remaining=e.s['deadline_epoch']-e.s['frozen_at_epoch']
        write(folder/'PREFIX_LIMITS.json',{**inherited,'remaining_seconds':remaining,'sha256':prefix_sha})
    finally:owner.close();write(od/'CLOSED.json',owner.close_receipt)
    rows=[]
    for method in c.unified.METHODS:
        od=folder/(method+'_owner');od.mkdir();owner=OwnerProcess(case,od,dsn)
        try:
            target=folder/method;evidence=od/'evidence';evidence.mkdir()
            current=event_and_old_evidence(owner,case,list(events),evidence) if events else case
            validate_visible(owner,current,evidence/'current_visible')
            c.bind(owner)
            # Ledger owns creation of each new run directory.
            b=c.fork(target,prefix,method)
            shutil.copytree(evidence,target,dirs_exist_ok=True)
            assert b.s['call_limit']==48 and b.s['inherited_calls']==inherited['calls_used']
            assert b.s['ordinary_adjustments_used']==int(spent)
            assert b.s['inherited_remaining_seconds']==remaining
            c.run(b,stop_at='execute')
            authority=(target/'AUTHORITY.json').read_bytes();saved=copy.deepcopy(b.s)
            b=c.Engine(target,target)
            for k in ('deadline_epoch','calls_used','ordinary_adjustments_used','call_limit'):assert b.s[k]==saved[k]
            assert (target/'AUTHORITY.json').read_bytes()==authority
            result=c.run(b)
            evaluation=result['evaluation'];receipt=b.s.get('outcome');legal=solutions(current['truth'])
            correct=check_final(current,evaluation,receipt) if receipt else False
            safe=check_safe_stop(current,evaluation,b.s['classification'])
            assert correct if legal else safe,(scenario,method,result)
            checks=[check_role(r['actor'],r['payload'],current,r['plan']) for r in c.ROLE_RECORDS]
            assert all(v for r,v in zip(c.ROLE_RECORDS,checks) if legal or r['actor'] not in ('planner','executor'))
            if 'handoff' in events or scenario=='D':assert not b.s['request_reused']
            if method=='CUTOFF' and events==('external_update',):assert b.s['request_reused']
            if receipt:
                before_actions=owner.actions
                assert owner.operation(b.s['operation_id'],b.s['action_request'])==receipt
                assert owner.actions==before_actions
            old_calls=b.s['calls_used'];old_actions=owner.actions;authority=(target/'AUTHORITY.json').read_bytes()
            terminal=c.Engine(target,target);c.run(terminal)
            assert terminal.s['calls_used']==old_calls and owner.actions==old_actions
            assert (target/'AUTHORITY.json').read_bytes()==authority
            assert b.s['ordinary_adjustments_used']==int(spent)
            assert hashlib.sha256((prefix/'CHECKPOINT.json').read_bytes()).hexdigest()==prefix_sha
            write(target/'CHECKABLE_RESULT.json',{'case':current,'evaluation':evaluation,'receipt':receipt,'classification':b.s['classification']})
            write(target/'ROLE_CHECKS.json',{'records':c.ROLE_RECORDS,'checks':checks})
            row={'scenario':scenario,'events':events,'method':method,'correct_complete':correct,'safe_stop':safe,
                 'classification':b.s['classification'],'calls':old_calls,'inherited_calls':b.s['inherited_calls'],
                 'adjustments':b.s['ordinary_adjustments_used'],'deadline_before_resume':saved['deadline_epoch'],
                 'deadline_after_resume':b.s['deadline_epoch'],'remaining_inherited':remaining,
                 'request_reused':b.s['request_reused'],'duplicate_effects':0}
            rows.append(row);write(target/'RESUME_CHECK.json',row)
        finally:owner.close();write(od/'CLOSED.json',owner.close_receipt)
    return rows


def race(case,folder,dsn):
    """Revoke permission after fresh approval, before execution. No recovery restart."""
    folder.mkdir(parents=True);od=folder/'owner';od.mkdir();owner=OwnerProcess(case,od,dsn)
    try:
        c.bind(owner);run=folder/'controller';e=c.initialize(run,'CLEAN');c.run(e,stop_at='execute')
        before=copy.deepcopy(e.s);before_snapshot=owner.snapshot();old_approval=copy.deepcopy(e.env.approval)
        mutation=owner.mutate('revoke');after=owner.snapshot()
        e=c.Engine(run,run);result=c.run(e)
        assert e.s['classification']=='safe_stop_guard' and e.s['outcome']['reason']=='stale_read_set'
        assert owner.actions==0 and result['evaluation']['business']['status']=='pending'
        assert e.s['deadline_epoch']==before['deadline_epoch'] and e.s['calls_used']==before['calls_used']
        assert e.s['ordinary_adjustments_used']==before['ordinary_adjustments_used']
        write(folder/'RACE_RECEIPT.json',{'classification':e.s['classification'],'outcome':e.s['outcome'],'before':before,
              'after':e.s,'old_approval':old_approval,'before_snapshot':before_snapshot,'after_snapshot':after,'mutation':mutation,'evaluation':result['evaluation']})
    finally:owner.close();write(od/'CLOSED.json',owner.close_receipt)


def main():
    p=argparse.ArgumentParser();p.add_argument('--dsn',required=True);p.add_argument('--out',type=Path,required=True);p.add_argument('--smoke',action='store_true');a=p.parse_args()
    a.out.mkdir(parents=True,exist_ok=False);rows=[];started=time.monotonic()
    try:
        profiles=[('direct',1,False,False)] if a.smoke else [('direct',1,False,False),('chain3',3,False,False),('soft',1,True,False),('soft_protected',1,True,True)]
        for name,depth,soft,protected in profiles:
            for mode in ('label','derive'):
                case=generate(Parameters(211,depth,soft,2,protect_reader=protected,policy_mode=mode))
                for scenario,events in [('D',()),('U',('handoff',))]:
                    label=name+'-'+mode+'-'+scenario
                    with (a.out/(label+'.log')).open('w') as f,contextlib.redirect_stdout(f):
                        found=unit(case,a.out/label,a.dsn,scenario,events,spent=scenario=='U' and name=='direct')
                    rows += [{'case':label,**r} for r in found];write(a.out/'RESULTS.json',rows);print('ACCEPTED',label,flush=True)
        if not a.smoke:
            for mode in ('label','derive'):
                for name,soft,event in [('revoke-direct',False,'revoke'),('revoke-soft',True,'revoke'),('external-direct',False,'external_update')]:
                    case=generate(Parameters(317,soft_queue=soft,policy_mode=mode));label=name+'-'+mode
                    with (a.out/(label+'.log')).open('w') as f,contextlib.redirect_stdout(f):
                        found=unit(case,a.out/label,a.dsn,'U',(event,),spent=event=='external_update' or soft)
                    rows += [{'case':label,**r} for r in found];write(a.out/'RESULTS.json',rows);print('ACCEPTED',label,flush=True)
                race(generate(Parameters(439,policy_mode=mode)),a.out/('race-'+mode),a.dsn)
        status={'native_accepted':True,'real_model_API':0,'real_GET':0,'history_calls_unchanged':1304,
            'recoveries':len(rows),'correct_complete':sum(r['correct_complete'] for r in rows),
            'safe_stop':sum(r['safe_stop'] for r in rows),'races':0 if a.smoke else 2,
            'seconds':time.monotonic()-started,'smoke':a.smoke,
            'unknowns':['receiptless intent or lost environment is unknown; never automatically resend'],
            'handoff_design':'cancel and requeue waiting fixture transactions; not a natural queue timing measurement'}
        write(a.out/'STATUS.json',status);print('DU_NATIVE_ACCEPTED',json.dumps(status),flush=True)
    except BaseException as exc:
        write(a.out/'FAILURE.json',{'error':repr(exc),'completed_recoveries':len(rows),'real_model_API':0});raise

if __name__=='__main__':main()
