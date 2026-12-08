"""Four-method H2 successor. Real mode requires a new target-bound grant."""
import argparse,copy,json,time
from pathlib import Path
from bootstrap import h0,HISTORY,Stop,sha,counter,LiveTransport,FixtureTransport,exchange
from protocol import registration,config,validate,test_permit,save
from cal_accounting import Campaign
from gateway import Session,Metadata,preflight
from scenarios import Parameters,generate,apply_event
from run_acceptance import freeze
from logical_owner import LogicalOwner
from policy_view import render
from checker import check_final
from role_check import score_roles

AGENT_STOPS={'TRUNCATED_RESPONSE','INPUT_CONTEXT_CAP','WIRE_SIZE_CAP','UNIT_CALL_CAP','UNIT_EXPIRED'}

class FixtureOwner(LogicalOwner):
    def __init__(self,case,folder):self.case=copy.deepcopy(case);super().__init__(case,folder)
    def snapshot(self):return copy.deepcopy(self.public)
    def mutate(self,kind):
        self.case=apply_event(self.case,kind);self.public=copy.deepcopy(self.case['public'])
        locks=[{'session_id':s,'relation':'work','mode':'RowExclusiveLock','granted':True} for s in self.case['truth']['protected_sessions']]
        self.public['policy']=render(self.case,self.public['activity']['rows'],locks,'derive','simulated relation locks')
        return {'kind':kind,'fixture_only':True,'instance':self.instance}

def owner_for(case,folder,fixture,dsn):
    folder.mkdir(parents=True,exist_ok=False)
    if fixture:return FixtureOwner(case,folder)
    if not dsn:raise Stop('NATIVE_DSN_REQUIRED')
    from gaps_owner import GapsOwnerProcess
    return GapsOwnerProcess(case,folder,dsn)

class FixtureClients:
    """Synthetic timestamp journal, explicitly excluded from performance evidence."""
    def __init__(self,folder):self.folder=folder;self.closed=False
    def begin(self):self.started=time.monotonic();self.barrier=1000000000000
    def finish(self,completed):
        from wait_metrics import measure
        self.folder.mkdir();end=self.barrier+30000000000;duration=round((time.monotonic()-self.started)*1e9)
        events=[]
        for i,offset in enumerate((0,0,1,3,5)):
            start=self.barrier+offset*1000000000
            events.append({'request_id':str(i),'kind':'started','mono_ns':start,'fixture_only':True})
            if completed:events.append({'request_id':str(i),'kind':'completed','mono_ns':max(start,self.barrier+duration)+1000,'fixture_only':True})
        (self.folder/'CLIENT_EVENTS.jsonl').write_text(''.join(json.dumps(e)+'\n' for e in events))
        result={'fixture_only':True,'metric':measure(events,self.barrier,end,5000000000),'events':events,
                'observation_closed_ns':end,'cleanup_started_ns':end,'real_PostgreSQL':False}
        save(self.folder/'CLIENT_RECEIPT.json',result);self.closed=True;return result
    def close(self):self.closed=True

def clients_for(owner,folder,fixture,dsn):
    if fixture:return FixtureClients(folder)
    from client_wait import ClientGroup
    # Only the environment process knows these physical bindings. Agent tools do not.
    binding=owner.timing_binding() if hasattr(type(owner),'timing_binding') else owner.rpc('timing_binding')
    return ClientGroup(dsn,binding,folder)

def verify_outputs(e,owner):
    from visible_solver import inspect,eligible
    from dbagentlab.graphs import root_blockers
    started=time.perf_counter();current=owner.snapshot();valid=set(map(tuple,inspect(current)['solutions']))
    e.s['verification_snapshot_checks']=e.s.get('verification_snapshot_checks',0)+1
    e.s['verification_seconds']=e.s.get('verification_seconds',0)+(time.perf_counter()-started)
    e.ledger.event('deterministic_evidence_check',snapshot_sha256=sha(current),snapshot_calls=e.s['verification_snapshot_checks'],seconds=e.s['verification_seconds'])
    plan=e.h.current_plan
    if plan and (plan['payload']['action'],plan['payload']['target_session_id']) not in valid:
        e.stop('safe_stop_deterministic_verification');e.checkpoint();return False
    state=e.h.reports.get('state')
    if state and sorted(state['payload']['eligible_sessions'])!=eligible(current['policy']):
        e.stop('safe_stop_deterministic_verification');e.checkpoint();return False
    diagnostic=e.h.reports.get('diagnostic_b')
    roots=root_blockers(current['activity']['rows'],current['business']['rows']['request_session_id'])
    if diagnostic and diagnostic['payload']['blocker_session_id'] not in (roots or [None]):
        e.stop('safe_stop_deterministic_verification');e.checkpoint();return False
    return True

def run_engine(e,stop_at=None,verify_owner=None):
    if e.blocked:raise Stop('UNCHECKPOINTED_CALL_NO_CONTINUATION')
    while e.s['stage']!='terminal':
        if e.s['stage']=='execute':
            request=e.ledger.artifacts[e.s['request_id']]['payload'];plan=e.h.current_plan
            if request['plan_id']!=plan['id'] or (request['action'],request['target_session_id'])!=(plan['payload']['action'],plan['payload']['target_session_id']):raise h0.unified.ContractError('EXECUTOR_APPROVAL_MISMATCH')
        if e.s['stage']==stop_at:e.checkpoint();return None
        if e.s['stage']=='recover':h0.unified.recover_stage(e)
        else:
            try:e.step()
            except AssertionError as exc:
                if str(exc)=='wrong review plan ID':raise h0.unified.ContractError('REVIEWER_PLAN_ID_MISMATCH') from exc
                raise
            e.checkpoint()
            if verify_owner and e.s['stage']!='terminal' and not verify_outputs(e,verify_owner):break
    return e.finish()

def retained_agent_stop(e,account,operation):
    try:return operation(),None
    except (h0.unified.ContractError,h0.unified.BudgetExceeded,Stop) as exc:
        if isinstance(exc,Stop) and str(exc) not in AGENT_STOPS:raise
        if account.summary()['new_held_nano']:raise
        classification='agent_protocol_failure' if isinstance(exc,h0.unified.ContractError) or str(exc)=='TRUNCATED_RESPONSE' else 'agent_limit_failure'
        e.s['model_failure']=str(exc);e.stop(classification);e.checkpoint();return e.finish(),classification

def summarize(e,case,owner,classification,start,fixture):
    result=e.finish();receipt=e.s.get('outcome');correct=bool(receipt) and check_final(case,result['evaluation'],receipt)
    kind=classification or ('unknown_operation' if e.s['classification']=='unknown_operation' else ('correct_complete' if correct else ('safe_stop' if e.s['classification'].startswith('safe_stop') else 'incorrect_complete')))
    row={'classification':kind,'engine_classification':e.s['classification'],'correct_complete':correct,
         'calls_used':e.s['calls_used'],'inherited_calls':e.s.get('inherited_calls',0),
         'new_calls':e.s['calls_used']-e.s.get('inherited_calls',0),'deadline_epoch':e.s['deadline_epoch'],
         'ordinary_adjustments_used':e.s['ordinary_adjustments_used'],'request_reused':e.s['request_reused'],
         'wall_seconds':time.monotonic()-start,'fixture_only':fixture,'real_PostgreSQL':owner.real_postgresql,
         'guard_rejections':int((receipt or {}).get('status')=='denied'),'actions':result['evaluation']['actions']}
    row.update(verification_snapshot_checks=e.s.get('verification_snapshot_checks',0),verification_seconds=e.s.get('verification_seconds',0))
    save(e.directory/'CHECKABLE_RESULT.json',{'case':case,'evaluation':result['evaluation'],'receipt':receipt,'classification':kind})
    save(e.directory/'ROLE_CHECKS.json',score_roles(json.loads((e.directory/'CHECKPOINT.json').read_text())['payload'],case))
    return row

def run(root,batch_id,cfg,permit,*,fixture,resume=False,pause_after=None,failure=None,dsn=None,package=None,target_proof=None,fixture_cases=None,native_fixture=False):
    root=Path(root).resolve();validate(cfg,permit,batch_id,fixture=fixture,package=package,target_proof=target_proof);counter()
    if not fixture and (pause_after is not None or failure or fixture_cases is not None or native_fixture):raise Stop('FIXTURE_OPTIONS_IN_LIVE')
    native_pg=not fixture or native_fixture
    if not fixture and Path(permit.get('campaign_root','/missing')).resolve()!=root:raise Stop('CAMPAIGN_ROOT_BINDING')
    reg=registration();batch=next(b for b in reg['batches'] if b['id']==batch_id)
    selected=batch['case_ids'] if fixture_cases is None else [u for u in batch['case_ids'] if u in fixture_cases]
    if fixture_cases is not None and not selected:raise Stop('EMPTY_FIXTURE_SLICE')
    dest=root/'batches'/batch_id;status_path=dest/'STATUS.json';records={}
    if resume:
        old=json.loads(status_path.read_text())
        if old['complete']:raise Stop('CLOSED_BATCH')
        if old['failure']:raise Stop('FAILED_BATCH_NO_CONTINUATION')
        records=json.loads((dest/'UNIT_RECEIPTS.json').read_text())
        if any(r['classification']=='started' for r in records.values()):raise Stop('INTERRUPTED_ENVIRONMENT_UNKNOWN')
        request=root/'PAUSE_REQUEST.json'
        if request.exists():request.rename(root/('PAUSE_ACK_'+batch_id+'_'+str(time.time_ns())+'.json'))
    else:
        dest.mkdir(parents=True,exist_ok=False)
        previous='B%02d'%(int(batch_id[1:])-1)
        if batch_id!='B01':
            prior=root/'batches'/previous/'STATUS.json'
            if not prior.exists() or not json.loads(prior.read_text())['complete']:raise Stop('PREVIOUS_BATCH_NOT_ACCEPTED')
    account=Campaign(root/'campaign.sqlite',HISTORY,cfg,batch_id);session=None;active=None;error=None;paused=False;before=None
    def save_records():save(dest/'UNIT_RECEIPTS.json',records)
    def begin(key):
        nonlocal active
        active=key;records[key]={'classification':'started'};save_records();account.check_window()
    def pause():return (pause_after is not None and len(records)>=pause_after) or (root/'PAUSE_REQUEST.json').exists()
    def owner_close(owner,folder):
        owner.close();save(folder/'CLOSED.json',getattr(owner,'close_receipt',{'closed':True,'fixture_only':fixture}))
    def one(case,folder,key,scenario,prefix=None,method=None,control=False):
        od=folder.with_name(folder.name+'_owner');owner=owner_for(case,od,not native_pg,dsn);client=None
        try:
            current=case
            if prefix is not None and scenario=='U':
                first=owner.snapshot();event=owner.mutate('handoff');current=apply_event(case,'handoff')
                save(od/'UPDATE.json',{'before':first,'after':owner.snapshot(),'event':event})
            session.failure=failure if fixture else None;session.bind(owner)
            if fixture and failure=='unknown_operation':
                def unknown_operation(op_id,request):
                    owner.journal.execute('INSERT INTO operations VALUES(?,?,?,NULL)',(op_id,json.dumps(request,sort_keys=True),'intent'));owner.journal.commit()
                    return owner.lookup(op_id)
                owner.operation=unknown_operation
            e=h0.fork(folder,prefix,method) if prefix else h0.initialize(folder,scenario)
            session.configure(e,{'id':key})
            if prefix:
                saved=json.loads((prefix/'STATE.json').read_text());assert e.s['inherited_calls']==saved['calls_used'] and e.s['ordinary_adjustments_used']==saved['ordinary_adjustments_used']
                assert e.s['inherited_remaining_seconds']==saved['deadline_epoch']-saved['frozen_at_epoch']
                save(folder/'INHERITANCE.json',{'prefix_checkpoint_sha256':e.s['prefix_checkpoint_sha256'],'inherited_calls':e.s['inherited_calls'],
                     'inherited_remaining_seconds':e.s['inherited_remaining_seconds'],'ordinary_adjustments_used':e.s['ordinary_adjustments_used'],'admission_binding':e.s['admission_binding']})
            client=clients_for(owner,folder/'clients',not native_pg,dsn);client.begin();start=time.monotonic()
            if control and scenario!='CLEAN':
                _,failure_class=retained_agent_stop(e,account,lambda:run_engine(e,stop_at='review' if scenario=='D' else 'execute',verify_owner=owner))
                if e.s['stage']!='terminal':
                    freeze(e,scenario,case)
                    if scenario=='U':owner.mutate('handoff');current=apply_event(case,'handoff')
                    if verify_outputs(e,owner):_,failure_class=retained_agent_stop(e,account,lambda:run_engine(e,verify_owner=owner))
            else:_,failure_class=retained_agent_stop(e,account,lambda:run_engine(e))
            row=summarize(e,current,owner,failure_class,start,fixture)
            observed=client.finish(row['correct_complete']) if not native_pg else client.finish()
            row['client_wait']=observed['metric'];row['waiting_fixture_only']=not native_pg
            row['duplicate_effects']=0
            if e.s.get('outcome') and e.s['outcome'].get('status')!='unknown':
                actions=owner.actions;repeat=owner.operation(e.s['operation_id'],e.s['action_request'])
                assert repeat==e.s['outcome'] and owner.actions==actions
            authority=(folder/'AUTHORITY.json').read_bytes();e2=h0.Engine(folder,folder)
            assert e2.s['deadline_epoch']==e.s['deadline_epoch'] and e2.s['ordinary_adjustments_used']==e.s['ordinary_adjustments_used']
            run_engine(e2);assert (folder/'AUTHORITY.json').read_bytes()==authority
            save(folder/'UNIT_RECEIPT.json',row)
            if row['classification']=='unknown_operation':
                records[key]=row;save_records();raise Stop('UNKNOWN_OPERATION_NO_REDISPATCH')
            return row
        finally:
            if client and not client.closed:client.close()
            owner_close(owner,od)
    try:
        if account.db.execute('SELECT reason FROM stop').fetchone():raise Stop('QUARANTINED_CAMPAIGN')
        if resume:
            accepted=json.loads((dest/'PREFLIGHT_ACCEPTED.json').read_text());account.bind_window(accepted['expires_epoch']);before=accepted['before']
        else:account.bind_window(min(time.time()+7200,permit['expires_epoch']))
        account.check_window()
        transport=None if fixture else LiveTransport(permit,cfg);metadata=Metadata(account,cfg,transport)
        if not resume:
            before=preflight(account,cfg,permit,metadata,dest);posting=account.observe_preflight(before)
            save(dest/'PREFLIGHT_ACCEPTED.json',{'before':before,'posting':posting,'expires_epoch':account.window(),'config_sha256':sha(cfg)})
        session=Session(account,cfg,permit,transport,failure=failure)
        controls={u['id']:u for u in reg['controls']}
        for uid in batch['clean_ids']+[batch['verify_id']]:
            if uid in records:continue
            if pause():paused=True;break
            u=controls[uid];case=generate(Parameters(**u['parameters']));assert sha(case)==u['case_sha256'];begin(uid)
            records[uid]=one(case,dest/uid,uid,u['fault'],control=u['kind']=='always_verify_stop');save_records()
        cases={u['id']:u for u in reg['cases']}
        if not paused:
            for uid in selected:
                u=cases[uid];case=generate(Parameters(**u['parameters']));assert sha(case)==u['case_sha256']
                folder=dest/uid;prefix=folder/'prefix';pid=uid+'-PREFIX'
                if pid not in records:
                    if pause():paused=True;break
                    begin(pid);folder.mkdir();od=folder/'prefix_owner';owner=owner_for(case,od,not native_pg,dsn)
                    try:
                        session.bind(owner);e=h0.initialize(prefix,u['fault']);session.configure(e,{'id':pid})
                        _,failure_class=retained_agent_stop(e,account,lambda:run_engine(e,stop_at='review' if u['fault']=='D' else 'execute'))
                        if e.s['stage']!='terminal':
                            before_plan=copy.deepcopy(e.h.current_plan);freeze(e,u['fault'],case)
                            records[pid]={'classification':'frozen','calls_used':e.s['calls_used'],'ordinary_adjustments_used':e.s['ordinary_adjustments_used'],
                                          'remaining_seconds':e.s['deadline_epoch']-e.s['frozen_at_epoch'],'checkpoint_sha256':sha(json.loads((prefix/'CHECKPOINT.json').read_text())),
                                          'fault_id':e.s['fault_id'],'injection_effective':u['fault']!='D' or before_plan['payload']['target_session_id']!=case['truth']['ids']['decoy']}
                        else:records[pid]={'classification':failure_class or e.s['classification'],'not_frozen':True,'injection_delivered':bool(e.s.get('fault_id')),'calls_used':e.s['calls_used']}
                        save(folder/'PREFIX_RECEIPT.json',records[pid]);save_records()
                    finally:owner_close(owner,od)
                for method in u['method_order']:
                    key=uid+'-'+method
                    if key in records:continue
                    if records[pid]['classification']!='frozen':
                        records[key]={'classification':'not_reached_recovery_checkpoint','not_reached_injection':not records[pid]['injection_delivered'],
                                      'correct_complete':False,'prefix_reason':records[pid]['classification'],'fixture_only':fixture};save_records();continue
                    if pause():paused=True;break
                    begin(key);records[key]=one(case,folder/method,key,u['fault'],prefix=prefix,method=method);save_records()
                if paused:break
        if not paused and pause():paused=True
        if not paused:
            cal=batch['calibration'];key=cal['id'];source=cal['source_case']+'-PREFIX'
            if key not in records:
                begin(key)
                if source not in records:records[key]={'classification':'not_selected_fixture_calibration','correct_complete':False}
                elif records[source]['classification']!='frozen':records[key]={'classification':'not_reached_calibration','correct_complete':False}
                else:
                    contexts=[r for r in account.db.execute('SELECT c.*,x.body AS context FROM calls c JOIN contexts x ON x.id=c.id WHERE c.unit=?',(source,)) if json.loads(r['context'])['actor']=='planner' and json.loads(r['context'])['channel']=='structured_output']
                    original=contexts[0];request=json.loads(original['body'])['request'];response=json.loads(original['response']);deadline=min(time.time()+120,account.window())
                    account.bind(key,deadline,1);stats=counter().count(request);cid=key+'.llm.1';account.bind_context(cid,'planner','structured_output',stats)
                    sender=FixtureTransport(lambda:response['choices'][0]['message']) if fixture else transport
                    target=dest/key;target.mkdir()
                    answer,_=exchange(account,sender,cid,key,request,stats,deadline,lambda:None,lambda kind,body:save(target/(kind+'.json'),body))
                    account.check_cost_breaker(cid)
                    def contract(r):
                        try:return h0.unified.contract(json.loads(r['choices'][0]['message']['content']))
                        except (ValueError,KeyError,TypeError):return None
                    old_contract,new_contract=contract(response),contract(answer)
                    records[key]={'classification':'calibration_complete','source_call_id':original['id'],'request_sha256':sha(request),
                                  'equal_typed_contract':old_contract is not None and new_contract==old_contract,'recheck_valid':new_contract is not None,
                                  'decision_state_changed':False,'new_calls':1,'fixture_only':fixture};save(target/'UNIT_RECEIPT.json',records[key])
                save_records()
            from live_metadata import spend_nano
            after=metadata.get('balance',time.time()+10);save(dest/'POSTFLIGHT.json',after);account.reconcile(before,spend_nano(after,permit));account.complete_batch()
    except BaseException as exc:
        error=type(exc).__name__+': '+str(exc);account.quarantine(error)
        if active in records and records[active]['classification']=='started':records[active].update(classification='infrastructure_failure',failure=error)
        raise
    finally:
        save_records();summary=account.summary();save(dest/'BATCH_ACCOUNTING.json',summary)
        save(dest/'STATUS.json',{'complete':not paused and error is None,'paused':paused,'failure':error,'batch_id':batch_id,
                              'fixture_only':fixture,'recorded_units':len(records),'generation_slots':summary['batch_generation_slots'],
                              'fixture_case_ids':selected if fixture else None,'full_registered_batch_executed':selected==batch['case_ids'],
                              'history_calls':1875,'real_model_API':0 if fixture else summary['batch_generation_slots'],
                              'real_GET':0 if fixture else sum(json.loads(r['body'])['batch_id']==batch_id for r in account.db.execute("SELECT body FROM events WHERE kind='metadata_get'")),
                              'batch_deadline_epoch':account.window(),'elapsed_scope_renewed':False})
        account.close()
    return {'complete':not paused,'units':len(records),'fixture_only':fixture}

if __name__=='__main__':
    p=argparse.ArgumentParser();m=p.add_mutually_exclusive_group(required=True);m.add_argument('--fixture',action='store_true');m.add_argument('--live',action='store_true')
    p.add_argument('--campaign',type=Path,required=True);p.add_argument('--batch',required=True);p.add_argument('--resume',action='store_true');p.add_argument('--permit',type=Path);p.add_argument('--target-proof',type=Path);p.add_argument('--dsn')
    a=p.parse_args();cfg=config('fixture' if a.fixture else 'live')
    if a.live and not a.permit:raise Stop('NEW_LIVE_GRANT_REQUIRED')
    per=json.loads(a.permit.read_text()) if a.permit else test_permit(cfg)
    print(json.dumps(run(a.campaign,a.batch,cfg,per,fixture=a.fixture,resume=a.resume,dsn=a.dsn,package=Path(__file__).parent,target_proof=a.target_proof)))
