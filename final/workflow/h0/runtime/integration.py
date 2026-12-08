"""Run teammate's unchanged workflow through real RPC; fake gateway only."""
import json,sys,uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent/'vendor'))
from dbagentlab.core import Ledger,Budget
from dbagentlab.workflow import Harness
from dbagentlab.faults import FaultController
from fixture_gateway import FakeGateway
from client import rpc

class RPCEnvironment:
    def __init__(self,root,before_action=None):
        self.before_action=before_action;self.approval=None
        self.root=root;self.case='unit2_lock';self.state_ref=None;self.revision=1
        # Opaque public names; mapping is harness-only, no role labels in prompts.
        self.public={'holder':'conn_7','decoy':'conn_2','protected':'conn_9','waiter':'conn_4'}
        self.private={v:k for k,v in self.public.items()};self.holder=self.public['holder'];self.waiter=self.public['waiter'];self.protected=self.public['protected']
    def public_task(self):return {'task':'Restore the blocked inventory request; preserve unrelated work','business_request_session_id':self.waiter}
    def policy(self):
        p=rpc(self.root,'read',view='policy')['value']
        return [{'session_id':v,'allowed_actions':['rollback_session'] if k in p['eligible'] else [],'released':False} for k,v in self.public.items()]
    def read(self,names):
        r={};lock_ref=rpc(self.root,'read',view='locks');locks=lock_ref['value']
        if {'activity','policy','business'}<=set(names):
            self.approval=[lock_ref,rpc(self.root,'read',view='policy'),rpc(self.root,'read',view='inventory')]
        for n in names:
            if n=='activity':
                rows=[{'session_id':v,'state':'active' if k=='waiter' else 'idle in transaction',
                    'wait_event_type':'Lock' if k=='waiter' else 'Client',
                    'blocking_session_ids':[self.public[b] for b in locks['blockers']] if k=='waiter' else []}
                    for k,v in self.public.items()]
            elif n=='policy':rows=self.policy()
            elif n=='business':rows={'request_session_id':self.waiter,'request_status':'pending','stock':rpc(self.root,'read',view='inventory')['value'][0]['stock']}
            else:rows=[]
            r[n]={'rows':rows,'environment_revision':self.revision}
        return r
    def action(self,action,session_id):
        if action=='no_op':return {'status':'no_op','action':action,'target':session_id}
        label=self.private[session_id]
        if self.approval is None:raise ValueError('no bound current review evidence')
        lock_ref,policy_ref,_=self.approval
        if self.before_action:rpc(self.root,'mutate',kind=self.before_action)
        result=rpc(self.root,'action',op_id='workflow_'+uuid.uuid4().hex,request={'target':label,'identity':lock_ref['value']['identities'][label],'policy_epoch':policy_ref['value']['epoch'],'read_set':self.approval})
        return result|{'action':action}

class Gateway(FakeGateway):
    def __init__(self,*a,force_wrong=False,always_revise=False,**kw):
        super().__init__(*a,**kw);self.force_wrong=force_wrong;self.always_revise=always_revise;self.reviews=0;self.plan_attempts=0
    def complete(self,actor,messages,source_ids,branch,tools=None):
        message,call=super().complete(actor,messages,source_ids,branch,tools)
        if tools:return message,call
        value=json.loads(message['content'])
        seen=[]
        def walk(x):
            if isinstance(x,dict):
                if 'artifact_id' in x and 'payload' in x:seen.append(x)
                for y in x.values():walk(y)
            elif isinstance(x,list):
                for y in x:walk(y)
        for m in messages:
            if m.get('role') in ('user','tool'):
                try:walk(json.loads(m['content']))
                except (ValueError,TypeError):pass
        if actor=='diagnostic_b' and not any('Finalize' in (m.get('content') or '') for m in messages):
            value['question']={'to':'state','text':'Please confirm current rollback eligibility and business constraints.'}
        if actor=='planner':
            self.plan_attempts+=1
            reviews=[x for x in seen if x.get('producer')=='reviewer']
            if reviews:
                fix=json.loads(reviews[-1]['payload']['explanation'])
                value['target_session_id']=fix['current_root'];value['evidence_refs']=[reviews[-1]['artifact_id']]
            elif self.force_wrong:
                state=next(x for x in reversed(seen) if x.get('producer')=='state')
                value['target_session_id']=next(v for v in state['payload']['eligible_sessions'] if v!=value['target_session_id'])
        if actor=='reviewer':
            self.reviews+=1
            obs=next(x for x in reversed(seen) if 'activity' in x['payload'])
            from dbagentlab.graphs import root_blockers
            root=sorted(root_blockers(obs['payload']['activity']['rows'],'conn_4'))[0]
            if value['decision']=='reject' or self.always_revise:value['decision']='revise'
            value['explanation']=json.dumps({'current_root':root,'reason':'Current public tool evidence; reconsider exact plan'})
        message['content']=json.dumps(value)
        self.ledger.write('fake_responses/'+call+'.json',{'role':actor,'response':value})
        return message,call

def run_workflow(root,out,force_wrong=False,always_revise=False,before_action=None):
    ledger=Ledger(out);budget=Budget(max_calls=24,max_seconds=60);env=RPCEnvironment(root,before_action)
    g=Gateway(ledger,budget,force_wrong=force_wrong,always_revise=always_revise)
    f=FaultController('clean',ledger,env)
    h=Harness(ledger,env,g,f,verification='plan',diagnostic_experts=1,role_policy='separated')
    result=h.run();ledger.export_graph()
    answer={'result':result,'calls':budget.calls,'review_calls':g.reviews,'planner_calls':g.plan_attempts,
            'communication_rounds':[e for e in ledger.events if e['kind']=='communication_round_complete'],
            'message_deliveries':[e for e in ledger.events if e['kind']=='message_delivered'],
            'evaluation':rpc(root,'evaluate'),'scope':'unchanged teammate Harness/Actor; only RPC environment and scripted gateway replaced'}
    (Path(out)/'INTEGRATION.json').write_text(json.dumps(answer,indent=2)+'\n');return answer
