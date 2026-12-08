"""One wire/count/usage path for injected fake HTTP and permission-gated live HTTP.

No fallback to network. The acceptance runner always uses FixtureTransport.
"""
import copy,hashlib,json,os,time,urllib.request,urllib.error
import io
from pathlib import Path
from collections import Counter
from functools import lru_cache
from accounting import Campaign,Stop,encode,sha

MODEL='api-glm-5.3-flash'
HERE=Path(__file__).resolve().parent

class FullCounter:
    def __init__(self,assets):
        import tokenizers,jinja2
        from jinja2.sandbox import ImmutableSandboxedEnvironment
        from jinja2.utils import Namespace
        if tokenizers.__version__!='0.22.1':raise Stop('TOKENIZER_VERSION')
        self.tokenizer=tokenizers.Tokenizer.from_file(str(Path(assets)/'tokenizer.json'))
        self.tokenizer.no_truncation();self.tokenizer.no_padding()
        env=ImmutableSandboxedEnvironment(trim_blocks=True,lstrip_blocks=True,
            undefined=jinja2.StrictUndefined,extensions=['jinja2.ext.loopcontrols'])
        env.globals.clear();env.globals.update(namespace=Namespace,range=range)
        def reject(*a):raise Stop('TEMPLATE_REJECTED')
        env.globals['raise_exception']=reject
        env.filters['tojson']=lambda v,**kw:json.dumps(v,allow_nan=False,**kw)
        self.template=env.from_string((Path(assets)/'chat_template.jinja').read_text())
        self.identity={'tokenizers':tokenizers.__version__,'jinja2':jinja2.__version__,
            'assets':{n:hashlib.sha256((Path(assets)/n).read_bytes()).hexdigest() for n in ('tokenizer.json','chat_template.jinja','tokenizer_config.json')}}
    def count_text(self,s):return len(self.tokenizer.encode(s,add_special_tokens=False).ids)
    def count(self,request):
        # Template-only defaults and parsed function arguments; original wire is
        # unchanged and is hashed/saved separately, including every tool result.
        messages=copy.deepcopy(request['messages'])
        for m in messages:
            m.setdefault('tool_calls',[]);m.setdefault('reasoning_content',None)
            m.setdefault('tool_call_id','');m.setdefault('id','')
            for c in m['tool_calls']:
                c.setdefault('tool_call_id','')
                if isinstance(c['function']['arguments'],str):c['function']['arguments']=json.loads(c['function']['arguments'])
        rendered=self.template.render(messages=messages,tools=request.get('tools'),add_generation_prompt=True,
            reasoning_effort='low',clear_thinking=False)
        return {'prompt_tokens_local':self.count_text(rendered),'wire_sha256':sha(request),
            'messages_sha256':sha(request['messages']),'message_sha256s':[sha(m) for m in request['messages']],
            'message_count':len(messages),'role_counts':dict(Counter(m['role'] for m in messages)),
            'tool_schema_sha256':sha(request.get('tools',[])),
            'rendered_sha256':hashlib.sha256(rendered.encode()).hexdigest(),
            'wire_bytes':len(encode(request).encode()),'input_messages_dropped':0,'input_messages_truncated':0,
            'scope':'pinned upstream chat template including tools; server wrapping unverified',
            'server_token_bound_verified':False,'runtime':self.identity}

@lru_cache(maxsize=1)
def counter():return FullCounter(HERE/'tokenizer_assets')

def request_for(messages,tools,cap=2048):
    request={'model':MODEL,'messages':copy.deepcopy(messages),'temperature':0,'reasoning_effort':'low',
        'max_completion_tokens':cap,'stream':False,'n':1}
    if tools:
        request.update(tools=copy.deepcopy(tools),tool_choice={'type':'function','function':{'name':tools[0]['function']['name']}})
    else:request['response_format']={'type':'json_object'}
    if len(encode(request).encode())>100000:raise Stop('WIRE_SIZE_CAP')
    return request

class FixtureTransport:
    """An HTTP-shaped injected sender; never constructs sockets or reads keys."""
    def __init__(self,generate,*,failure=None):self.generate=generate;self.failure=failure;self.dispatches=0
    def send(self,request,timeout,call_id):
        self.dispatches+=1
        if self.failure in ('429','timeout'):
            return post(FixtureOpener(None,self.failure),'synthetic-offline-key',request,timeout)
        message=self.generate()
        completion=max(2,counter().count_text(encode(message)))+2
        prompt=counter().count(request)['prompt_tokens_local']+2
        response={'id':'fixture_'+call_id,'model':MODEL,'choices':[{'message':message,
            'finish_reason':'tool_calls' if message.get('tool_calls') else 'stop'}],
            'usage':{'prompt_tokens':prompt,'completion_tokens':completion,'total_tokens':prompt+completion,
                'prompt_tokens_details':{'cached_tokens':0},'completion_tokens_details':{'reasoning_tokens':2}}}
        if self.failure=='missing_usage':response.pop('usage')
        if self.failure=='bad_usage':response['usage']['total_tokens']+=1
        if self.failure=='duplicate_receipt':response['id']='fixture_duplicate'
        return post(FixtureOpener(response), 'synthetic-offline-key', request, timeout)

class FixtureOpener:
    """Exercises urllib request and response parsing with no socket capability."""
    def __init__(self,body,failure=None):self.body=body;self.failure=failure
    def open(self,request,timeout):
        assert request.full_url=='https://tritonai-api.ucsd.edu/v1/chat/completions'
        assert request.get_method()=='POST' and request.get_header('Authorization')=='Bearer synthetic-offline-key'
        assert timeout>0 and json.loads(request.data)['model']==MODEL
        if self.failure=='429':raise urllib.error.HTTPError(request.full_url,429,'fixture rate limit',{},io.BytesIO(b''))
        if self.failure=='timeout':raise TimeoutError('fixture timeout; no retry')
        return io.BytesIO(encode(self.body).encode())

def post(opener,key,request,timeout):
    r=urllib.request.Request('https://tritonai-api.ucsd.edu/v1/chat/completions',
        data=encode(request).encode(),method='POST',headers={'Authorization':'Bearer '+key,'Content-Type':'application/json'})
    try:
        with opener.open(r,timeout=min(timeout,90)) as f:raw=f.read(2000001)
    except urllib.error.HTTPError as exc:raise Stop('HTTP_'+str(exc.code)) from None
    if len(raw)>2000000:raise Stop('RESPONSE_SIZE_CAP')
    return json.loads(raw.decode().replace(key,'[REDACTED]'))

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*a,**kw):return None

class LiveTransport:
    """Only the later explicitly permitted live entry may instantiate this."""
    def __init__(self,permit,config):
        if not permit or permit.get('fixture_only') or permit.get('live_authorized') is not True or permit.get('config_sha256')!=sha(config) or permit.get('expires_epoch',0)<=time.time():raise Stop('LIVE_NOT_AUTHORIZED')
        if config['mode']!='live' or config.get('price_evidence','').startswith(('saved-','fixture')):raise Stop('LIVE_PRICE_NOT_VERIFIED')
        self.permit=permit;self.key=os.environ.get('OPENAI_API_KEY') or os.environ.get('TRITONAI_API_KEY')
        if not self.key:raise Stop('MISSING_ENV_CREDENTIAL')
        self.opener=urllib.request.build_opener(NoRedirect());self.gets=0
    def send(self,request,timeout,call_id):
        return post(self.opener,self.key,request,timeout)
    def metadata(self,kind,deadline):
        paths={'models':'/v1/models','prices':'/model/info','balance':'/key/info'}
        if kind not in paths or self.gets>=self.permit.get('max_metadata_GET',0) or time.time()>=deadline:raise Stop('METADATA_CAP')
        self.gets+=1
        request=urllib.request.Request('https://tritonai-api.ucsd.edu'+paths[kind],headers={'Authorization':'Bearer '+self.key})
        try:
            with self.opener.open(request,timeout=min(10,deadline-time.time())) as f:raw=f.read(2000001)
        except urllib.error.HTTPError as exc:raise Stop('HTTP_'+str(exc.code)) from None
        if len(raw)>2000000:raise Stop('METADATA_SIZE_CAP')
        from live_metadata import sanitize
        return sanitize(kind,json.loads(raw.decode().replace(self.key,'[REDACTED]')))

def exchange(campaign,transport,call_id,unit,request,stats,deadline,before_dispatch,record):
    saved=campaign.reserve(call_id,unit,request,stats)
    if saved is not None:return saved,True
    try:
        before_dispatch();campaign.dispatched(call_id)
        record('request',{'wire':request,'count':stats,'fixture':campaign.config['mode']=='fixture'})
        remaining=deadline-time.time()
        if remaining<=0:raise Stop('UNIT_EXPIRED')
        start=time.monotonic();response=transport.send(request,min(90,remaining),call_id)
        record('response',response)
        campaign.settle(call_id,response)
        usage=response['usage'];local=stats['prompt_tokens_local']
        record('receipt',{'provider_id':response['id'],'usage':usage,'input_local':local,
            'input_provider':usage['prompt_tokens'],'provider_local_delta':usage['prompt_tokens']-local,
            'reasoning_in_completion_not_added_twice':True,'latency_seconds':time.monotonic()-start,
            'fixture':campaign.config['mode']=='fixture','invoice_verified':False})
        if response['choices'][0].get('finish_reason') in ('length','content_filter'):raise Stop('TRUNCATED_RESPONSE')
        return response,False
    except BaseException as exc:
        campaign.fail(call_id,type(exc).__name__+':'+str(exc));record('failure',{'reason':str(exc),'no_retry':True});raise
