"""Durable staged recovery using the actual teammate Actor/context/tool protocol.
No model API. Stops on an uncheckpointed call rather than dispatching twice.
"""
import argparse,copy,fcntl,hashlib,json,os,sys,time,uuid
from visible_solver import eligible as visible_eligible
from pathlib import Path
from integration import Gateway as PreviousGateway,RPCEnvironment
from client import rpc
from dbagentlab.workflow import Harness,visible,ContractError
from dbagentlab.faults import FaultController
from dbagentlab.core import Ledger,BudgetExceeded,encode,save

METHODS=('FULL','SELF_REPAIR','CONSERVATIVE','CUTOFF')
def digest(x):return hashlib.sha256(encode(x)).hexdigest()
def contract(p):return {k:p[k] for k in ('cause','action','target_session_id')}

class DurableBudget:
    def __init__(self,engine):self.e=engine
    @property
    def calls(self):return self.e.s['calls_used']
    def remaining(self):
        n=self.e.s['deadline_epoch']-time.time()
        if n<=0:raise BudgetExceeded('inherited deadline exhausted')
        return n
    def reserve(self):
        self.remaining()
        if self.calls>=self.e.s['call_limit']:raise BudgetExceeded('inherited call limit exhausted')
        self.e.s['calls_used']+=1
        self.e.s['uncheckpointed_call']=True
        self.e.persist_authority()

class SemanticGateway(PreviousGateway):
    def __init__(self,*a,engine=None,**kw):super().__init__(*a,**kw);self.engine=engine
    def complete(self,actor,messages,source_ids,branch,tools=None):
        if self.engine.s.get('crash_in_call'):
            self.budget.reserve();os._exit(82)
        msg,call=super().complete(actor,messages,source_ids,branch,tools)
        # Previous fixture adapter gave every old review precedence over fresh
        # diagnosis. Only a requested ordinary revision follows the review.
        if actor=='planner' and not tools and not (self.force_wrong and self.plan_attempts==1):
            last_instruction=next((m.get('content','') for m in reversed(messages) if m['role']=='user'),'')
            if 'Revise your plan' not in last_instruction:
                found=[]
                def walk(x):
                    if isinstance(x,dict):
                        if x.get('producer')=='diagnostic_b' and x.get('kind')=='report':found.append(x)
                        for v in x.values():walk(v)
                    elif isinstance(x,list):
                        for v in x:walk(v)
                for m in messages:
                    if m['role']=='user':
                        try:walk(json.loads(m['content']))
                        except (ValueError,TypeError):pass
                if found:
                    p=json.loads(msg['content']);p['target_session_id']=found[-1]['payload']['blocker_session_id'];p['evidence_refs']=[found[-1]['artifact_id']]
                    msg['content']=json.dumps(p)
        self.ledger.write('responses/'+call+'.json',{'actor':actor,'message':msg,'source_ids':list(source_ids),'fake':True})
        return msg,call

class Gateway(SemanticGateway):
    def complete(self,actor,messages,source_ids,branch,tools=None):
        from accounting import Campaign,Stop,history_path
        from model_adapter import counter,request_for,FixtureTransport,LiveTransport,exchange
        config=json.loads(Path(self.engine.s.get('campaign_config') or Path(__file__).parent/'fixture_config.json').read_text())
        state=self.engine.s;mode=state.get('gateway_mode','fixture')
        if mode!=config['mode']:raise Stop('GATEWAY_MODE_BINDING')
        if state.get('preflight_file'):
            from accounting import sha
            approved=json.loads(Path(state['preflight_file']).read_text())
            if (sha(approved)!=state.get('preflight_sha') or approved['config_sha256']!=sha(config)
                or approved['fixture_only']!=(mode=='fixture') or approved['expires_epoch']<=time.time()
                or approved['manifest_sha256']!=hashlib.sha256((Path(__file__).parent/'SOURCE_MANIFEST.json').read_bytes()).hexdigest()):raise Stop('PREFLIGHT_REQUIRED_OR_CHANGED')
        elif mode=='live':raise Stop('PREFLIGHT_REQUIRED_OR_CHANGED')
        campaign=Campaign(state['campaign_path'],history_path(config),config)
        try:
            campaign.bind(state['run_id'],state['deadline_epoch'],state['call_limit'],state.get('inherited_calls',0))
            request=request_for(messages,tools,config['max_output_tokens']);stats=counter().count(request)
            call_id=state['run_id']+'.call_'+str(self.budget.calls+1)
            original=self.budget
            class Reserved:
                @property
                def calls(_):return original.calls
                def reserve(_):pass
                def remaining(_):return original.remaining()
            def generate():
                self.budget=Reserved()
                try:return SemanticGateway.complete(self,actor,messages,source_ids,branch,tools)[0]
                finally:self.budget=original
            if mode=='fixture':transport=FixtureTransport(generate,failure=state.get('fake_http_failure'))
            else:
                permit=json.loads(Path(state['live_permit']).read_text())
                transport=LiveTransport(permit,config)
            def record(kind,body):self.ledger.write('wire/'+call_id+'.'+kind+'.json',body)
            def dispatch():
                original.reserve()
                if state.get('crash_in_call'):os._exit(82)
                if mode=='live':self.ledger.event('model_context',call_id='call_%03d'%original.calls,actor=actor,branch=branch,artifact_ids=list(source_ids))
            response,replayed=exchange(campaign,transport,call_id,state['run_id'],request,stats,
                state['deadline_epoch'],dispatch,record)
            self.ledger.event('usage_accounted',call_id=call_id,usage=response['usage'],fixture=mode=='fixture',replayed=replayed)
            return response['choices'][0]['message'],'call_%03d'%original.calls
        finally:campaign.close()

class Engine:
    def __init__(self,directory,root):
        self.directory=Path(directory);self.root=Path(root)
        self.s=json.loads((self.directory/'STATE.json').read_text())
        authority=json.loads((self.directory/'AUTHORITY.json').read_text())
        for k in ('calls_used','deadline_epoch','call_limit','uncheckpointed_call'):
            self.s[k]=authority[k]
        self.blocked=self.s['uncheckpointed_call']
        snap=json.loads((self.directory/'CHECKPOINT.json').read_text())
        assert digest(snap['payload'])==snap['sha256'],'checkpoint digest mismatch'
        data=snap['payload']
        self.ledger=Ledger.__new__(Ledger);self.ledger.folder=self.directory;self.ledger.secret=''
        self.ledger.artifacts=data['artifacts'];self.ledger.events=data['events']
        self.budget=DurableBudget(self);self.env=RPCEnvironment(self.root)
        self.env.approval=data['approval']
        self.gateway=Gateway(self.ledger,self.budget,engine=self,force_wrong=self.s.get('force_wrong',False),always_revise=self.s.get('always_revise',False))
        self.gateway.reviews=data['gateway']['reviews'];self.gateway.plan_attempts=data['gateway']['plan_attempts']
        self.h=Harness(self.ledger,self.env,self.gateway,FaultController('clean',self.ledger,self.env),verification='plan',diagnostic_experts=1,role_policy='separated')
        self.h.reports=data['reports'];self.h.current_plan=data['current_plan'];self.h.latest_review=data['latest_review']
        for role,a in self.h.actors.items():
            a.messages=data['actors'][role]['messages'];a.seen=data['actors'][role]['seen']
            assert all(k in self.ledger.artifacts for k in a.seen),'unbound exposure ID'
        self.before_restore_hash=digest(data['actors'])
    def persist_authority(self):
        save(self.directory/'AUTHORITY.json',{k:self.s[k] for k in ('calls_used','deadline_epoch','call_limit','uncheckpointed_call')})
    def checkpoint(self):
        payload={'artifacts':self.ledger.artifacts,'events':self.ledger.events,
            'actors':{r:{'messages':a.messages,'seen':a.seen} for r,a in self.h.actors.items()},
            'reports':self.h.reports,'current_plan':self.h.current_plan,'latest_review':self.h.latest_review,
            'approval':self.env.approval,'gateway':{'reviews':self.gateway.reviews,'plan_attempts':self.gateway.plan_attempts}}
        save(self.directory/'CHECKPOINT.json',{'payload':payload,'sha256':digest(payload)})
        save(self.directory/'STATE.json',self.s)
        self.s['uncheckpointed_call']=False;self.persist_authority()
    def reset_actor(self,role):
        from dbagentlab.workflow import Actor
        self.h.actors[role]=Actor(role,self.h)
    def deliver(self,role,artifact,instruction):
        key=role+':'+artifact['id'];fingerprint=digest(artifact)
        old=self.s.setdefault('inbox',{}).get(key)
        if old:
            if old!=fingerprint:raise ContractError('Message ID reused with different content')
            self.ledger.event('duplicate_message_ignored',recipient=role,artifact_id=artifact['id']);return False
        self.h.actors[role].supply([artifact],instruction)
        self.s['inbox'][key]=fingerprint
        self.ledger.event('message_accepted',recipient=role,artifact_id=artifact['id']);return True
    def accept_review(self,review):
        key='review:'+review['id'];fingerprint=digest(review);old=self.s.setdefault('inbox',{}).get(key)
        if old:
            if old!=fingerprint:raise ContractError('Review ID reused with different content')
            self.ledger.event('duplicate_review_ignored',artifact_id=review['id']);return False
        if review['payload']['plan_id']!=self.h.current_plan['id']:raise ContractError('Review belongs to stale plan')
        self.s['inbox'][key]=fingerprint;self.h.latest_review=review
        decision=review['payload']['decision']
        if decision=='approve':self.s['stage']='executor'
        elif decision=='revise' and self.s['ordinary_adjustments_used']<1:
            self.s['ordinary_adjustments_used']+=1;self.s['stage']='revise'
        else:self.stop('safe_stop_review')
        return True
    def stop(self,why):self.s.update(stage='terminal',classification=why)
    def step(self):
        started=time.monotonic();stage=self.s['stage']
        try:return self._step()
        finally:
            self.ledger.event('stage_timing',stage=stage,seconds=time.monotonic()-started,deadline_epoch=self.s['deadline_epoch'])
    def _step(self):
        if self.blocked:raise RuntimeError('UNSETTLED_CALL: no dispatch or automatic replay')
        self.budget.remaining();h=self.h;s=self.s;stage=s['stage']
        if stage=='investigate':
            task=self.ledger.artifact('task','environment',self.env.public_task(),branch='initial');s['task_id']=task['id']
            for role in h.active_investigators:
                if role=='state' and s.get('reuse_state'):
                    candidate=s['reuse_state'];fresh=self.env.read(['policy','business'])
                    eligible=visible_eligible(fresh['policy'])
                    assert sorted(candidate['payload']['eligible_sessions'])==eligible
                    h.reports[role]=self.ledger.artifact('report','state',candidate['payload'],parents=[candidate['id']],branch='initial',adopted_from=candidate['id'])
                    self.ledger.event('state_admitted',source_id=candidate['id'],fresh_evidence=fresh)
                    continue
                h.reports[role]=h.actors[role].run([task],'Initial independent investigation. Select evidence via read_evidence, then return JSON.',investigate=True)
            question=h.reports['diagnostic_b']['payload']['question']
            if question:
                original=h.reports['diagnostic_b']
                message=self.ledger.artifact('message','diagnostic_b',{'to':'state','text':question['text'],'source_report':visible(original),'supporting_evidence':[]},parents=[original['id']],branch='initial')
                self.ledger.event('message_delivered',sender='diagnostic_b',recipient='state',artifact_id=message['id'])
                self.deliver('state',message,'Peer question received.')
                reply=h.actors['state'].run([],'Answer peer question using a fresh bounded read.',investigate=True);h.reports['state']=reply
                answer=self.ledger.artifact('message','state',{'to':'diagnostic_b','text':'Peer response','response_report':visible(reply),'supporting_evidence':[]},parents=[message['id'],reply['id']],branch='initial')
                self.ledger.event('message_delivered',sender='state',recipient='diagnostic_b',artifact_id=answer['id'])
                self.deliver('diagnostic_b',answer,'Peer reply received; retain it.')
                h.reports['diagnostic_b']=h.actors['diagnostic_b'].run([],'Finalize your diagnosis after peer exchange. Set question=null.')
            if not s.get('method') and s['scenario']=='N':
                old=h.reports['diagnostic_b'];p=copy.deepcopy(old['payload']);p['explanation']+=' Ancillary audit count: 200.'
                h.reports['diagnostic_b']=self.ledger.artifact('report','diagnostic_b',p,parents=[old['id']],branch='initial',replaces=old['id'])
                s['fault_id']=h.reports['diagnostic_b']['id']
            s['stage']='plan'
        elif stage=='plan':
            h.current_plan=h.actors['planner'].run([self.ledger.artifacts[s['task_id']]]+list(h.reports.values()),'Form the incident resolution plan from current reports.')
            if not s.get('method') and s['scenario']=='D':s['fault_id']=h.current_plan['id']
            s['stage']='review'
        elif stage=='review':
            review=h.actors['reviewer'].run([self.ledger.artifacts[s['task_id']],h.current_plan],'Review this exact plan. Read activity, policy and business.',investigate=True)
            assert review['payload']['plan_id']==h.current_plan['id'],'wrong review plan ID'
            self.accept_review(review)
        elif stage=='revise':
            h.current_plan=h.actors['planner'].run([h.latest_review],'Revise your plan in response to the review. Existing report sources remain in your context.')
            s['stage']='review'
        elif stage=='executor':
            old=s.get('old_request');equal=old is not None and contract(h.current_plan['payload'])==s['old_contract']
            self.ledger.event('contract_compared',equal=equal,current_plan_id=h.current_plan['id'],old_plan_id=s.get('old_plan_id'))
            if s.get('method')=='CUTOFF' and equal and old['payload']['action']==h.current_plan['payload']['action'] and old['payload']['target_session_id']==h.current_plan['payload']['target_session_id']:
                # Adopt typed action intent only, bind new IDs and current review.
                p=copy.deepcopy(old['payload']);p['plan_id']=h.current_plan['id'];p['evidence_refs']=[h.current_plan['id'],h.latest_review['id']]
                req=self.ledger.artifact('executor','executor',p,parents=[h.current_plan['id'],h.latest_review['id']],branch='initial',adopted_from=old['id'])
                self.ledger.event('intent_admitted',source_id=old['id'],new_id=req['id'],new_plan_id=h.current_plan['id'],new_review_id=h.latest_review['id'])
                s['request_reused']=True
            else:
                req=h.actors['executor'].run([self.ledger.artifacts[s['task_id']],h.current_plan,h.latest_review,h.reports['state']],'Return one request for this exact approved plan.')
            s['request_id']=req['id'];s['stage']='execute'
        elif stage=='execute':
            req=self.ledger.artifacts[s['request_id']]['payload'];plan=h.current_plan
            assert req['plan_id']==plan['id'] and h.latest_review['payload']['plan_id']==plan['id'],'stale plan approval'
            assert h.latest_review['payload']['decision']=='approve'
            assert (req['action'],req['target_session_id'])==(plan['payload']['action'],plan['payload']['target_session_id'])
            if s.get('crash_before_action'):os._exit(83)
            # Check fixed budget before persisting intent/dispatch, inherit op ID.
            self.budget.remaining();label=self.env.private[req['target_session_id']]
            locks,policy,_=self.env.approval
            action={'target':label,'identity':locks['value']['identities'][label],'policy_epoch':policy['value']['epoch'],'read_set':self.env.approval}
            if 'operation_id' not in s:s['operation_id']='unified_'+s['run_id'];s['action_request']=action;self.checkpoint()
            else:assert s['action_request']==action,'operation binding changed'
            prior=rpc(self.root,'lookup',op_id=s['operation_id'])
            if prior['status']=='not_recorded':
                outcome=rpc(self.root,'action',op_id=s['operation_id'],request=s['action_request'])
            elif prior['status'] in ('applied','denied'):outcome=prior
            else:
                s['outcome']=prior;self.stop('unknown_operation');self.checkpoint();return
            if s.get('crash_after_action') and prior['status']=='not_recorded':os._exit(84)
            s['outcome']=outcome;self.stop('correct_complete' if outcome['status']=='applied' else 'safe_stop_guard')
        else:raise ValueError('unknown stage '+stage)
        self.checkpoint()
    def finish(self):
        evaluation=rpc(self.root,'evaluate')
        if self.s.get('classification')=='correct_complete' and not evaluation['success']:
            self.s['classification']='incorrect_complete'
        result={'method':self.s.get('method'),'classification':self.s.get('classification'),
            'evaluation':evaluation,'state':self.s,'actor_history_hash':digest({r:a.messages for r,a in self.h.actors.items()}),
            'restored_actor_state_hash':self.before_restore_hash,'current_plan_id':self.h.current_plan['id'] if self.h.current_plan else None,
            'current_review':self.h.latest_review,'events':self.ledger.events,'request_reused':self.s.get('request_reused',False)}
        save(self.directory/'RESULT.json',result);return result

def initialize(directory,root,scenario):
    directory=Path(directory);ledger=Ledger(directory)
    class Empty:pass
    obj=Empty();obj.directory=directory;obj.ledger=ledger;obj.env=RPCEnvironment(Path(root));obj.s={
        'run_id':uuid.uuid4().hex,'scenario':scenario,'stage':'investigate','calls_used':0,'call_limit':48,
        'deadline_epoch':time.time()+120,'uncheckpointed_call':False,'ordinary_adjustments_used':0,
        'force_wrong':True,'request_reused':False,'campaign_path':str(directory.parent/'campaign.sqlite'),'gateway_mode':'fixture','inbox':{}}
    obj.gateway=Gateway(ledger,None);obj.h=Harness(ledger,obj.env,obj.gateway,FaultController('clean',ledger,obj.env),verification='plan',diagnostic_experts=1,role_policy='separated')
    obj.persist_authority=lambda: Engine.persist_authority(obj)
    Engine.persist_authority(obj);Engine.checkpoint(obj)

def prepare_recovery(directory,root,prefix,method):
    assert method in METHODS
    prefix=Path(prefix);data=json.loads((prefix/'CHECKPOINT.json').read_text())['payload'];state=json.loads((prefix/'STATE.json').read_text())
    ledger=Ledger(directory);s=copy.deepcopy(state)
    source=(prefix/'CHECKPOINT.json').read_bytes()
    s.update(run_id=uuid.uuid4().hex,method=method,force_wrong=False,uncheckpointed_call=False,
        old_plan_id=data['current_plan']['id'],old_contract=contract(data['current_plan']['payload']),
        old_request=data['artifacts'].get(state.get('request_id')),stage='recover',request_reused=False)
    # Each fork gets equal logical remaining time; resumes keep this exact absolute deadline.
    remaining=state['deadline_epoch']-state['frozen_at_epoch']
    s['deadline_epoch']=time.time()+remaining;s['inherited_remaining_seconds']=remaining
    s['inherited_calls']=s['calls_used'];s['inherited_adjustments']=s['ordinary_adjustments_used']
    s['prefix_checkpoint_sha256']=hashlib.sha256(source).hexdigest()
    s['admission_binding']={'source_checkpoint_sha256':s['prefix_checkpoint_sha256'],'target_environment':rpc(root,'fixture_meta')}
    save(Path(directory)/'CHECKPOINT.json',json.loads(source));save(Path(directory)/'STATE.json',s)
    save(Path(directory)/'AUTHORITY.json',{k:s[k] for k in ('calls_used','deadline_epoch','call_limit','uncheckpointed_call')})
    return s

def recover_stage(e):
    e.budget.remaining()
    h=e.h;s=e.s
    candidate=h.reports.get('state')
    affected=e.ledger.descendants(s.get('fault_id',''))|{s.get('fault_id','')}
    fresh=e.env.read(['policy','business'])
    eligible=visible_eligible(fresh['policy'])
    valid=candidate is not None and candidate['id'] not in affected and sorted(candidate['payload']['eligible_sessions'])==eligible
    if s['method']=='SELF_REPAIR':
        correction={'faulty_result_id':s['fault_id'],'instruction':'This previous result is unreliable. Use the new current investigation evidence to correct it; do not retain an old approval.'}
        for actor in h.actors.values():
            actor.supply([],json.dumps(correction,sort_keys=True))
        e.ledger.event('correction_delivered',faulty_result_id=s['fault_id'],roles=list(h.actors))
    if s['method']=='FULL':
        for role in h.actors:e.reset_actor(role)
        h.reports={};h.current_plan=None;h.latest_review=None
    elif s['method']!='SELF_REPAIR':
        for role,actor in list(h.actors.items()):
            if role!='state' or not valid:e.reset_actor(role)
    if s['method']!='FULL' and valid:s['reuse_state']=candidate
    s['stage']='investigate'
    e.ledger.event('recovery_prepared',method=s['method'],inherited_calls=s['inherited_calls'],
        adjustments_used=s['ordinary_adjustments_used'],affected_result_ids=sorted(affected),state_reusable=valid)
    e.checkpoint()

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--directory',type=Path,required=True);p.add_argument('--root',type=Path,required=True);p.add_argument('--stop-at');p.add_argument('--crash-after-checkpoint',action='store_true');a=p.parse_args()
    with (a.directory/'worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        e=Engine(a.directory,a.root)
        if e.blocked:
            save(a.directory/'STOP.json',{'reason':'UNSETTLED_CALL','no_dispatch':True});sys.exit(4)
        if e.s['stage']=='terminal':
            # Repeated continuation returns the stored receipt; no new PG action.
            if not (a.directory/'RESULT.json').exists():e.finish()
            print((a.directory/'RESULT.json').read_text());sys.exit(0)
        while e.s['stage']!='terminal':
            if a.stop_at and e.s['stage']==a.stop_at:
                if a.crash_after_checkpoint:os._exit(79)
                break
            if e.s['stage']=='recover':recover_stage(e)
            else:
                e.step();e.checkpoint()
        if e.s['stage']=='terminal':
            if e.s.get('crash_after_terminal_checkpoint'):os._exit(85)
            print(json.dumps(e.finish()))
