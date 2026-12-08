"""One complete wire/count/usage path for saved fake HTTP and future live HTTP."""
import copy,json,time
from bootstrap import h0,counter,request_for,exchange,FixtureTransport,LiveTransport,Stop,sha,MODEL
SESSION=None

class Session:
    def __init__(self,account,config,permit,transport=None,failure=None):
        self.account,self.config,self.permit=account,config,permit
        self.live_transport=transport;self.failure=failure;self.fake_dispatches=0
    def bind(self,owner):
        global SESSION
        SESSION=self;h0.bind(owner);h0.unified.Gateway.complete=complete
    def configure(self,engine,unit):
        binding={'unit_id':unit['id'],'registration_sha256':self.config['registration_sha256'],
                 'config_sha256':sha(self.config),'batch_deadline_epoch':self.account.window()}
        previous=engine.s.get('calibration_binding')
        inherited_fork=(engine.s.get('stage')=='recover' and engine.s.get('inherited_calls')==engine.s['calls_used'])
        if previous and previous!=binding:
            if not inherited_fork or previous['config_sha256']!=binding['config_sha256']:raise Stop('UNIT_BINDING_CHANGED')
        if previous is None:
            if engine.s['calls_used']!=0:raise Stop('INITIAL_BINDING_AFTER_CALLS')
            engine.s['deadline_epoch']=min(engine.s['deadline_epoch'],self.account.window())
        engine.s['gateway_mode']=self.config['mode']
        engine.s['calibration_binding']=binding;engine.checkpoint()
        self.account.bind(unit['id'],engine.s['deadline_epoch'],engine.s['call_limit'],engine.s.get('inherited_calls',0))


def complete(gateway,actor,messages,source_ids,branch,tools=None):
    session=SESSION
    if session is None:raise Stop('CALIBRATION_SESSION_REQUIRED')
    engine=gateway.engine;state=engine.s;unit=state['calibration_binding']['unit_id'];cfg=session.config
    session.account.check_window()
    if time.time()>=session.permit['expires_epoch']:raise Stop('PERMISSION_EXPIRED')
    if state['calibration_binding']['config_sha256']!=sha(cfg):raise Stop('CONFIG_BINDING')
    session.account.bind(unit,state['deadline_epoch'],state['call_limit'],state.get('inherited_calls',0))
    wire=request_for(messages,tools,cfg['max_output_tokens']);stats=counter().count(wire)
    call_id=unit+'.llm.'+str(gateway.budget.calls+1)
    session.account.bind_context(call_id,actor,'tool_selection' if tools else 'structured_output',stats)
    original=gateway.budget
    class Reserved:
        @property
        def calls(self):return original.calls
        def reserve(self):pass
        def remaining(self):return original.remaining()
    def generate():
        gateway.budget=Reserved()
        try:return h0.complete(gateway,actor,messages,source_ids,branch,tools)[0]
        finally:gateway.budget=original
    if cfg['mode']=='fixture':
        base=FixtureTransport(generate,failure=session.failure)
        class Counted:
            def send(self,request,timeout,identifier):
                session.fake_dispatches+=1
                response=base.send(request,timeout,identifier)
                if session.failure=='malformed_json' and not request.get('tools'):
                    response['choices'][0]['message']={'content':'{invalid-json'}
                    from bootstrap import encode
                    completion=counter().count_text(encode(response['choices'][0]['message']))+2
                    response['usage'].update(completion_tokens=completion,total_tokens=response['usage']['prompt_tokens']+completion)
                if session.failure=='overpriced':
                    response['usage'].update(completion_tokens=20000,total_tokens=response['usage']['prompt_tokens']+20000)
                if session.failure=='planner_wrong_once' and actor=='planner' and state['ordinary_adjustments_used']==0:
                    from bootstrap import encode
                    payload=json.loads(response['choices'][0]['message']['content'])
                    payload.update(action='no_op',target_session_id=None,explanation='TEST ONLY: incorrect first proposal.')
                    response['choices'][0]['message']={'content':json.dumps(payload)}
                    completion=counter().count_text(encode(response['choices'][0]['message']))+2
                    response['usage'].update(completion_tokens=completion,total_tokens=response['usage']['prompt_tokens']+completion)
                if ((session.failure=='reviewer_stale_plan' and actor=='reviewer') or
                    (session.failure=='executor_stale_plan' and actor=='executor')) and not request.get('tools'):
                    from bootstrap import encode
                    payload=json.loads(response['choices'][0]['message']['content'])
                    payload['plan_id']='test_only_unbound_plan'
                    response['choices'][0]['message']={'content':json.dumps(payload)}
                    completion=counter().count_text(encode(response['choices'][0]['message']))+2
                    response['usage'].update(completion_tokens=completion,total_tokens=response['usage']['prompt_tokens']+completion)
                return response
        transport=Counted()
    else:
        if session.live_transport is None:raise Stop('PERMITTED_LIVE_TRANSPORT_REQUIRED')
        transport=session.live_transport
    def dispatch():
        original.reserve()
        gateway.ledger.event('model_context',actor=actor,call_id='call_%03d'%original.calls,
                              artifact_ids=list(source_ids),fixture=cfg['mode']=='fixture')
    def record(kind,body):gateway.ledger.write('wire/'+call_id+'.'+kind+'.json',body)
    response,replayed=exchange(session.account,transport,call_id,unit,wire,stats,state['deadline_epoch'],dispatch,record)
    session.account.check_cost_breaker(call_id)
    gateway.ledger.event('usage_accounted',call_id=call_id,usage=response['usage'],fixture=cfg['mode']=='fixture',replayed=replayed)
    message=response['choices'][0]['message']
    if not isinstance(message,dict):raise Stop('MODEL_RESPONSE_SHAPE')
    return message,'call_%03d'%original.calls

class Metadata:
    def __init__(self,account,config,transport=None,failure=None):
        self.account,self.config,self.transport,self.failure=account,config,transport,failure
    def get(self,kind,deadline):
        deadline=min(deadline,self.account.window())
        self.account.metadata_slot(kind,deadline)
        if self.failure=='429':raise Stop('HTTP_429')
        if self.transport is not None:return self.transport.metadata(kind,deadline)
        if kind=='models':return {'data':[{'id':MODEL}]}
        if kind=='prices':
            return {'data':[{'model_name':MODEL,'model_info':{'input_cost_per_token':.00000015,
                    'output_cost_per_token':.0000005,'cache_read_input_token_cost':.00000004,
                    'max_input_tokens':500000,'max_output_tokens':500000}}]}
        if kind=='balance':
            from decimal import Decimal
            extra=self.account.summary()['new_usage_cost_nano']
            if self.failure=='billing_mismatch' and extra:extra+=1000000000
            return {'info':{'spend':str(Decimal(680026050+extra)/Decimal(1000000000)),'max_budget':'50'}}
        raise Stop('METADATA_KIND')


def preflight(account,config,permit,metadata,out):
    from live_metadata import validate_preflight,nano
    packets={};deadline=time.time()+30
    for kind in ('models','prices','balance'):
        packets[kind]=metadata.get(kind,deadline)
        (out/'PREFLIGHT.json').write_text(json.dumps(packets,indent=2)+'\n')
    # Legacy metadata validation's batch budget parameter is read only here.
    cfg=dict(config,batch_cap_nano=config['stage_cap_nano'])
    before=validate_preflight(packets['models'],packets['prices'],packets['balance'],cfg,permit)
    selected=[r['model_info'] for r in packets['prices']['data'] if r['model_name']==MODEL]
    if any(p['max_input_tokens']!=config['server_input_bound'] or p['max_output_tokens']!=config['server_output_bound'] for p in selected):raise Stop('SERVICE_BOUNDS_CHANGED')
    return before
