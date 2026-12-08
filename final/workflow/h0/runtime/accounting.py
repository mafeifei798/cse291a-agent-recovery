"""Append-only inherited history plus one shared, restartable usage authority.

All amounts are integer nano USD. Fixture costs stay in a separate simulation
authority; importing history never edits historical records or releases holds.
"""
import hashlib,json,sqlite3,time
from pathlib import Path

HISTORY_SHA='d986220d76bcccbc7c8b1d20ba951836bf5a2314202583a24223d9ae82bad781'
HERE=Path(__file__).resolve().parent
ANCHOR=HERE/'history/HISTORY_527_EVIDENCE.json'
def encode(v):return json.dumps(v,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)
def sha(v):return hashlib.sha256(encode(v).encode()).hexdigest()
def integer(v):return type(v) is int and v>=0
class Stop(RuntimeError):pass

def history_path(config):
    name=config.get('history_file','HISTORY_527_EVIDENCE.json')
    if not isinstance(name,str) or Path(name).name!=name or not name.startswith('HISTORY_') or not name.endswith('_EVIDENCE.json'):raise Stop('HISTORY_PATH')
    path=(HERE/'history'/name).resolve()
    if path.parent!=(HERE/'history').resolve():raise Stop('HISTORY_PATH')
    return path

def load_history(path,expected_sha=HISTORY_SHA):
    path=Path(path)
    if path.resolve().parent!=(HERE/'history').resolve():raise Stop('HISTORY_PATH')
    anchor_raw=ANCHOR.read_bytes()
    if hashlib.sha256(anchor_raw).hexdigest()!=HISTORY_SHA:raise Stop('HISTORY_ANCHOR_HASH')
    raw=path.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=expected_sha:raise Stop('HISTORY_HASH')
    anchor=json.loads(anchor_raw);h=json.loads(raw)
    rows=h['old_receipts']+h['new_receipts'];base=anchor['old_receipts']+anchor['new_receipts']
    if rows[:len(base)]!=base or len(rows)!=len({r['call_id'] for r in rows}):raise Stop('HISTORY_PREFIX')
    if h['recorded_chain_calls']!=len(rows) or h['historical_bank_calls']!=447 or h['database_total_calls']!=len(rows)-447:raise Stop('HISTORY_COUNTS')
    additions=rows[len(base):]
    if not all(integer(q.get('cost_nano')) for q in additions):raise Stop('HISTORY_NEW_COST')
    extra=sum(q['cost_nano'] for q in additions)
    if h['known_project_nano']!=anchor['known_project_nano']+extra or h['L_known_nano']!=anchor['L_known_nano']+extra:raise Stop('HISTORY_COST')
    holds=h['holds'];by_id={q['id']:q for q in holds}
    if len(by_id)!=len(holds) or any(by_id.get(q['id'])!=q for q in anchor['holds']):raise Stop('HISTORY_HOLDS')
    if not all(integer(q.get('amount_nano')) for q in holds):raise Stop('HISTORY_HELD')
    if h['project_held_nano']!=sum(q['amount_nano'] for q in holds) or h['L_held_nano']!=sum(q['amount_nano'] for q in holds if 'L' in q['scope']):raise Stop('HISTORY_HELD')
    return h

DEFAULTS={'mode':'fixture','project_cap_nano':20000000000,'pilot_cap_nano':2000000000,
    'batch_cap_nano':250000000,'batch_call_cap':3000,'input_nano':150,'output_nano':500,
    'cached_input_nano':40,'max_output_tokens':2048,'local_prompt_cap':16000,
    'request_hold_nano':50000000,'price_evidence':'saved-20261101-rates-not-live-verified',
    'history_sha256':HISTORY_SHA,'history_file':'HISTORY_527_EVIDENCE.json','series_generation_cap':240,'prior_metadata_GET':11,'cumulative_metadata_GET_cap':15}

class Campaign:
    def __init__(self,path,history,config=None):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        self.config=dict(DEFAULTS if config is None else config)
        if Path(history).resolve()!=history_path(self.config):raise Stop('HISTORY_BINDING')
        self.h=load_history(history,self.config['history_sha256'])
        if self.config['mode'] not in ('fixture','live'):raise Stop('MODE')
        # Existing project / umbrella pilot limits are never raised by this adapter.
        if self.config['project_cap_nano']!=20000000000 or self.config['pilot_cap_nano']!=2000000000:raise Stop('CAP_CHANGED')
        self.db=sqlite3.connect(self.path,timeout=10,isolation_level=None)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=DELETE');self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS meta(id INTEGER PRIMARY KEY,body TEXT);
          CREATE TABLE IF NOT EXISTS history(id TEXT PRIMARY KEY,body TEXT);
          CREATE TABLE IF NOT EXISTS units(id TEXT PRIMARY KEY,deadline REAL,cap INTEGER,inherited INTEGER);
          CREATE TABLE IF NOT EXISTS calls(id TEXT PRIMARY KEY,unit TEXT,request_sha TEXT,status TEXT,
            reserved INTEGER,cost INTEGER,body TEXT,response TEXT,provider_id TEXT UNIQUE);
          CREATE TABLE IF NOT EXISTS observations(seq INTEGER PRIMARY KEY,body TEXT);
          CREATE TABLE IF NOT EXISTS stop(id INTEGER PRIMARY KEY,reason TEXT);
          CREATE TRIGGER IF NOT EXISTS immutable_unit_update BEFORE UPDATE ON units BEGIN SELECT RAISE(ABORT,'fixed unit'); END;
          CREATE TRIGGER IF NOT EXISTS immutable_unit_delete BEFORE DELETE ON units BEGIN SELECT RAISE(ABORT,'fixed unit'); END;
          CREATE TRIGGER IF NOT EXISTS immutable_history_update BEFORE UPDATE ON history BEGIN SELECT RAISE(ABORT,'immutable history'); END;
          CREATE TRIGGER IF NOT EXISTS immutable_history_delete BEFORE DELETE ON history BEGIN SELECT RAISE(ABORT,'immutable history'); END;''')
        binding=encode({'config':self.config,'history_sha256':HISTORY_SHA,'history_file':'HISTORY_527_EVIDENCE.json','series_generation_cap':240,'prior_metadata_GET':11,'cumulative_metadata_GET_cap':15})
        self.db.execute('BEGIN IMMEDIATE')
        try:
            old=self.db.execute('SELECT body FROM meta WHERE id=1').fetchone()
            if old:
                if old['body']!=binding:raise Stop('AUTHORITY_CONFIG_CHANGED')
            else:
                self.db.execute('INSERT INTO meta VALUES(1,?)',(binding,))
                self.db.executemany('INSERT INTO history VALUES(?,?)',[(r['call_id'],encode(r)) for r in self.h['old_receipts']+self.h['new_receipts']])
            self.db.commit()
        except BaseException:self.db.rollback();raise
    def close(self):self.db.close()
    def bind(self,unit,deadline,cap,inherited):
        row=self.db.execute('SELECT * FROM units WHERE id=?',(unit,)).fetchone()
        values=(deadline,cap,inherited)
        if row:
            if tuple(row[k] for k in ('deadline','cap','inherited'))!=values:raise Stop('UNIT_LIMIT_RESET')
        else:self.db.execute('INSERT INTO units VALUES(?,?,?,?)',(unit,*values))
    def summary(self):
        rows=self.db.execute('SELECT status,reserved,cost FROM calls').fetchall()
        cost=sum(r['cost'] or 0 for r in rows);held=sum(r['reserved'] for r in rows if r['status']!='settled')
        return {'mode':self.config['mode'],'inherited_bank_calls':447,'inherited_total_calls':self.h['recorded_chain_calls'],'inherited_database_calls':self.h['database_total_calls'],'new_calls':len(rows),
            'new_usage_cost_nano':cost,'new_held_nano':held,'historical_known_nano':self.h['known_project_nano'],
            'historical_held_nano':self.h['project_held_nano'],'holds':self.h['holds'],
            'project_committed_nano':self.h['known_project_nano']+self.h['project_held_nano']+cost+held,
            'historical_provider_unposted_known_nano':None,'invoice_verified':False}
    def quarantine(self,reason):self.db.execute('INSERT OR IGNORE INTO stop VALUES(1,?)',(reason,))
    def reserve(self,call_id,unit,request,stats):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.db.execute('SELECT 1 FROM history WHERE id=?',(call_id,)).fetchone():raise Stop('HISTORICAL_CALL_REPLAY')
            old=self.db.execute('SELECT * FROM calls WHERE id=?',(call_id,)).fetchone()
            if old:
                if old['request_sha']!=sha(request):raise Stop('CALL_ID_DIFFERENT_REQUEST')
                if old['status']=='settled':self.db.commit();return json.loads(old['response'])
                raise Stop('UNSETTLED_CALL_NO_REDISPATCH')
            if self.db.execute("SELECT 1 FROM calls WHERE status!='settled' LIMIT 1").fetchone():raise Stop('PENDING_CALL_BLOCKS_BATCH')
            stopped=self.db.execute('SELECT reason FROM stop').fetchone()
            if stopped:raise Stop('BATCH_STOPPED:'+stopped['reason'])
            u=self.db.execute('SELECT * FROM units WHERE id=?',(unit,)).fetchone()
            if not u or time.time()>=u['deadline']:raise Stop('UNIT_EXPIRED')
            used=self.db.execute('SELECT count(*) FROM calls WHERE unit=?',(unit,)).fetchone()[0]
            if used+u['inherited']>=u['cap']:raise Stop('UNIT_CALL_CAP')
            summary=self.summary();c=self.config;reserve=c['request_hold_nano']
            if stats['prompt_tokens_local']>c['local_prompt_cap']:raise Stop('INPUT_CONTEXT_CAP')
            if summary['new_calls']>=c['batch_call_cap']:raise Stop('BATCH_CALL_CAP')
            if self.h['database_total_calls']+summary['new_calls']>=c['series_generation_cap']:raise Stop('SERIES_CALL_CAP')
            new=summary['new_usage_cost_nano']+summary['new_held_nano']+reserve
            if new>c['batch_cap_nano'] or self.h['known_project_nano']+self.h['project_held_nano']+new>c['project_cap_nano'] or self.h['L_known_nano']+self.h['L_held_nano']+new>c['pilot_cap_nano']:raise Stop('INSUFFICIENT_BUDGET')
            self.db.execute('INSERT INTO calls VALUES(?,?,?,?,?,?,?,?,?)',(call_id,unit,sha(request),'reserved',reserve,0,encode({'request':request,'count':stats}),None,None))
            self.db.commit();return None
        except BaseException:self.db.rollback();raise
    def dispatched(self,call_id):
        self.db.execute("UPDATE calls SET status='dispatched' WHERE id=? AND status='reserved'",(call_id,))
    def fail(self,call_id,reason):
        self.db.execute("UPDATE calls SET status='unknown' WHERE id=? AND status!='settled'",(call_id,));self.quarantine(reason)
    def settle(self,call_id,response):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            row=self.db.execute('SELECT * FROM calls WHERE id=?',(call_id,)).fetchone()
            if row['status']=='settled':
                if row['response']!=encode(response):raise Stop('RECEIPT_CHANGED')
                self.db.commit();return
            u=response.get('usage');fields=('prompt_tokens','completion_tokens','total_tokens')
            if not isinstance(u,dict) or not all(integer(u.get(k)) for k in fields) or u['total_tokens']!=u['prompt_tokens']+u['completion_tokens']:raise Stop('USAGE_MISSING_OR_INVALID')
            details=u.get('completion_tokens_details') or {};prompt=u.get('prompt_tokens_details') or {}
            if not isinstance(details,dict) or not isinstance(prompt,dict):raise Stop('USAGE_DETAILS')
            reasoning=details.get('reasoning_tokens',0);cached=prompt.get('cached_tokens',0)
            if not integer(reasoning) or reasoning>u['completion_tokens'] or not integer(cached) or cached>u['prompt_tokens']:raise Stop('USAGE_DETAILS')
            if response.get('model') not in ('api-glm-5.3-flash','GLM-5.3-Flash'):raise Stop('RESPONSE_MODEL')
            pid=response.get('id')
            if not isinstance(pid,str) or not pid:raise Stop('MISSING_RECEIPT_ID')
            c=self.config;cost=(u['prompt_tokens']-cached)*c['input_nano']+cached*c['cached_input_nano']+u['completion_tokens']*c['output_nano']
            overrun=cost>row['reserved']
            self.db.execute("UPDATE calls SET status='settled',cost=?,response=?,provider_id=? WHERE id=?",(cost,encode(response),pid,call_id))
            self.db.commit()
        except BaseException:self.db.rollback();raise
        if overrun:
            self.quarantine('COST_EXCEEDS_RESERVE')
            raise Stop('COST_EXCEEDS_RESERVE')
    def reconcile(self,before,after):
        # Aggregate balance has an interval of <=1 nano USD; token prices stay exact.
        def interval(v):
            if integer(v):return {'lo_nano':v,'hi_nano':v,'raw_decimal':str(v/1000000000)}
            if not isinstance(v,dict) or not integer(v.get('lo_nano')) or not integer(v.get('hi_nano')) or not 0<=v['hi_nano']-v['lo_nano']<=1:raise Stop('BILLING_INVALID')
            return v
        b=interval(before);a=interval(after);cost=self.summary()['new_usage_cost_nano']
        low=a['lo_nano']-b['hi_nano'];high=a['hi_nano']-b['lo_nano']
        possible=max(low,0)<=min(high,cost)
        observation={'before':b,'after':a,'delta_lo_nano':low,'delta_hi_nano':high,
            'new_usage_cost_nano':cost,'compatible_with_batch_usage':possible,
            'unposted_new_known_lo_nano':max(0,cost-high),'unposted_new_known_hi_nano':max(0,cost-low),
            'old_holds_released_nano':0,'invoice_verified':False,'precision_policy':'enclosing_integer_nano_interval'}
        self.db.execute('INSERT INTO observations(body) VALUES(?)',(encode(observation),))
        if not possible:self.quarantine('BILLING_MISMATCH');raise Stop('BILLING_MISMATCH')
        return observation
