"""Independent H0-stage authority; old pilot ledgers and all holds are read-only.

Integer nano-USD; provider usage is local evidence, not a paid invoice. This
module never opens HTTP or reads credentials.
"""
import copy,hashlib,json,sqlite3,time
from pathlib import Path
from bootstrap import Stop,encode,sha,integer,HISTORY_SHA


def load_history(path,expected=HISTORY_SHA):
    raw=Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest()!=expected or expected!=HISTORY_SHA:raise Stop('HISTORY_HASH')
    h=json.loads(raw);rows=h['old_receipts']+h['new_receipts']
    if h.get('fixture_only') or h.get('synthetic_usage'):raise Stop('SYNTHETIC_HISTORY')
    if len(rows)!=1875 or h['recorded_chain_calls']!=1875 or len({r['call_id'] for r in rows})!=1875:raise Stop('HISTORY_COUNTS')
    if h['historical_bank_calls']!=447 or h['database_total_calls']!=1428:raise Stop('HISTORY_COUNTS')
    if h['known_project_nano']!=687444150 or h['project_held_nano']!=1146222550:raise Stop('HISTORY_MONEY')
    if h.get('H0_known_nano')!=230204800 or h.get('H0_held_nano')!=0 or h['cumulative_GET_used']!=47:raise Stop('H0_HISTORY_MONEY')
    if sum(r['amount_nano'] for r in h['holds'])!=h['project_held_nano'] or len(h['holds'])!=3:raise Stop('HISTORY_HOLDS')
    return h

class Campaign:
    def __init__(self,path,history,config,batch_id="B01"):
        self.batch_id=batch_id
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        self.config=copy.deepcopy(config);self.h=load_history(history,config['history_sha256'])
        for k in ('project_cap_nano','stage_cap_nano','batch_call_cap','local_prompt_cap','server_input_bound','server_output_bound','input_nano','output_nano','cached_input_nano','max_output_tokens','max_metadata_GET'):
            if not integer(config.get(k)):raise Stop('CONFIG_AMOUNT:'+k)
        if config['mode'] not in ('fixture','live'):raise Stop('MODE')
        if config['project_cap_nano']!=20000000000 or config['stage_cap_nano']!=4000000000:raise Stop('DRAFT_SCOPE_CHANGED')
        self.db=sqlite3.connect(self.path,timeout=10,isolation_level=None);self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=DELETE');self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS meta(id INTEGER PRIMARY KEY,body TEXT);
        CREATE TABLE IF NOT EXISTS history(id TEXT PRIMARY KEY,body TEXT);
        CREATE TABLE IF NOT EXISTS units(id TEXT PRIMARY KEY,deadline REAL,cap INTEGER,inherited INTEGER);
        CREATE TABLE IF NOT EXISTS calls(id TEXT PRIMARY KEY,unit TEXT,request_sha TEXT,status TEXT,reserved INTEGER,cost INTEGER,body TEXT,response TEXT,provider_id TEXT UNIQUE);
        CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY,kind TEXT,body TEXT);
        CREATE TABLE IF NOT EXISTS observations(seq INTEGER PRIMARY KEY,body TEXT);
        CREATE TABLE IF NOT EXISTS stop(id INTEGER PRIMARY KEY,reason TEXT);
        CREATE TABLE IF NOT EXISTS batch_window(id INTEGER PRIMARY KEY,deadline REAL);
        CREATE TABLE IF NOT EXISTS batch_scopes(id TEXT PRIMARY KEY,deadline REAL,closed INTEGER);
        CREATE TABLE IF NOT EXISTS contexts(id TEXT PRIMARY KEY,body TEXT);
        CREATE TRIGGER IF NOT EXISTS fixed_batch_deadline BEFORE UPDATE OF deadline ON batch_scopes BEGIN SELECT RAISE(ABORT,'fixed batch deadline');END;
        CREATE TRIGGER IF NOT EXISTS no_delete_batch BEFORE DELETE ON batch_scopes BEGIN SELECT RAISE(ABORT,'fixed batch');END;
        CREATE TRIGGER IF NOT EXISTS immutable_history_update BEFORE UPDATE ON history BEGIN SELECT RAISE(ABORT,'immutable history');END;
        CREATE TRIGGER IF NOT EXISTS immutable_history_delete BEFORE DELETE ON history BEGIN SELECT RAISE(ABORT,'immutable history');END;
        CREATE TRIGGER IF NOT EXISTS immutable_unit_update BEFORE UPDATE ON units BEGIN SELECT RAISE(ABORT,'fixed unit');END;
        CREATE TRIGGER IF NOT EXISTS immutable_unit_delete BEFORE DELETE ON units BEGIN SELECT RAISE(ABORT,'fixed unit');END;
        CREATE TRIGGER IF NOT EXISTS immutable_window_update BEFORE UPDATE ON batch_window BEGIN SELECT RAISE(ABORT,'fixed batch window');END;
        CREATE TRIGGER IF NOT EXISTS immutable_window_delete BEFORE DELETE ON batch_window BEGIN SELECT RAISE(ABORT,'fixed batch window');END;
        ''')
        seal=Path(__file__).with_name('ENTRY_FREEZE.json')
        if not seal.exists() and config['mode']=='live':raise Stop('ENTRY_CODE_SEAL_REQUIRED')
        binding=encode({'config':config,'history_sha256':HISTORY_SHA,'history_calls':1875,
                        'entry_freeze_sha256':hashlib.sha256(seal.read_bytes()).hexdigest() if seal.exists() else 'unsealed_fixture_only'})
        self.db.execute('BEGIN IMMEDIATE')
        try:
            old=self.db.execute('SELECT body FROM meta WHERE id=1').fetchone()
            if old and old['body']!=binding:raise Stop('AUTHORITY_CONFIG_CHANGED')
            if not old:
                self.db.execute('INSERT INTO meta VALUES(1,?)',(binding,))
                self.db.executemany('INSERT INTO history VALUES(?,?)',[(r['call_id'],encode(r)) for r in self.h['old_receipts']+self.h['new_receipts']])
            self.db.commit()
        except BaseException:self.db.rollback();self.db.close();raise
    def event(self,kind,body):self.db.execute('INSERT INTO events(kind,body) VALUES(?,?)',(kind,encode(dict(body,batch_id=self.batch_id))))
    def close(self):self.db.close()
    def quarantine(self,reason):self.db.execute('INSERT OR IGNORE INTO stop VALUES(1,?)',(str(reason),))
    def bind_window(self,deadline):
        old=self.db.execute('SELECT deadline,closed FROM batch_scopes WHERE id=?',(self.batch_id,)).fetchone()
        if old:
            if old['closed']:raise Stop('CLOSED_BATCH')
            if old['deadline']!=deadline:raise Stop('BATCH_WINDOW_RESET')
        else:self.db.execute('INSERT INTO batch_scopes VALUES(?,?,0)',(self.batch_id,deadline))
    def window(self):
        row=self.db.execute('SELECT deadline FROM batch_scopes WHERE id=?',(self.batch_id,)).fetchone()
        if not row:raise Stop('BATCH_WINDOW_REQUIRED')
        return row['deadline']
    def complete_batch(self):
        self.db.execute('UPDATE batch_scopes SET closed=1 WHERE id=?',(self.batch_id,))
    def check_window(self):
        if time.time()>=self.window():raise Stop('BATCH_EXPIRED')
    def bind(self,unit,deadline,cap,inherited=0):
        row=self.db.execute('SELECT * FROM units WHERE id=?',(unit,)).fetchone();values=(deadline,cap,inherited)
        if row:
            if tuple(row[k] for k in ('deadline','cap','inherited'))!=values:raise Stop('UNIT_LIMIT_RESET')
        else:
            if cap>48 or not integer(cap) or not integer(inherited) or cap<inherited:raise Stop('UNIT_CALL_CAP')
            self.db.execute('INSERT INTO units VALUES(?,?,?,?)',(unit,*values))
    def summary(self):
        rows=self.db.execute('SELECT status,reserved,cost,unit FROM calls').fetchall()
        batch=[r for r in rows if r['unit'].startswith('H2-'+self.batch_id+'-')]
        cost=sum(r['cost'] or 0 for r in rows);held=sum(r['reserved'] for r in rows if r['status'] not in ('settled','cancelled_no_dispatch'))
        return {'batch_id':self.batch_id,'batch_generation_slots':len(batch),'batch_usage_cost_nano':sum(r['cost'] or 0 for r in batch),'batch_held_nano':sum(r['reserved'] for r in batch if r['status'] not in ('settled','cancelled_no_dispatch')),'mode':self.config['mode'],'inherited_total_calls':1875,'inherited_bank_calls':447,'inherited_database_calls':1428,
            'new_call_slots':len(rows),'new_sent_or_uncertain_calls':sum(r['status']!='cancelled_no_dispatch' for r in rows),
            'new_usage_cost_nano':cost,'new_held_nano':held,'historical_known_nano':self.h['known_project_nano'],
            'historical_held_nano':self.h['project_held_nano'],'holds':copy.deepcopy(self.h['holds']),
            'project_committed_nano':self.h['known_project_nano']+self.h['project_held_nano']+cost+held,
            'historical_H0_known_nano':self.h['H0_known_nano'],'historical_H0_held_nano':self.h['H0_held_nano'],
            'stage_committed_nano':self.h['H0_known_nano']+self.h['H0_held_nano']+cost+held,'metadata_GET':self.db.execute("SELECT count(*) FROM events WHERE kind='metadata_get'").fetchone()[0],
            'invoice_verified':False,'historical_L_known_nano_unchanged':self.h['L_known_nano'],'historical_L_held_nano_unchanged':self.h['L_held_nano']}
    def request_reserve(self):
        c=self.config
        # Full provider bounds cover hidden wrapping and reasoning while max_completion
        # semantics remain unverified. No cache discount is assumed for a reserve.
        return c['server_input_bound']*c['input_nano']+c['server_output_bound']*c['output_nano']
    def reserve(self,call_id,unit,request,stats):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.db.execute('SELECT 1 FROM history WHERE id=?',(call_id,)).fetchone():raise Stop('HISTORICAL_CALL_REPLAY')
            old=self.db.execute('SELECT * FROM calls WHERE id=?',(call_id,)).fetchone()
            if old:
                if old['unit']!=unit or old['request_sha']!=sha(request):raise Stop('CALL_ID_DIFFERENT_REQUEST')
                if old['status']=='settled':self.db.commit();return json.loads(old['response'])
                raise Stop('UNSETTLED_CALL_NO_REDISPATCH')
            if self.db.execute("SELECT 1 FROM calls WHERE status NOT IN ('settled','cancelled_no_dispatch')").fetchone():raise Stop('PENDING_CALL_BLOCKS_BATCH')
            self.check_window()
            stopped=self.db.execute('SELECT reason FROM stop').fetchone()
            if stopped:raise Stop('BATCH_STOPPED:'+stopped['reason'])
            u=self.db.execute('SELECT * FROM units WHERE id=?',(unit,)).fetchone()
            if not u or time.time()>=u['deadline']:raise Stop('UNIT_EXPIRED')
            used=self.db.execute('SELECT count(*) FROM calls WHERE unit=?',(unit,)).fetchone()[0]
            if used+u['inherited']>=u['cap']:raise Stop('UNIT_CALL_CAP')
            if stats.get('wire_sha256')!=sha(request) or stats.get('input_messages_dropped') or stats.get('input_messages_truncated'):raise Stop('COUNTER_BINDING')
            if stats['prompt_tokens_local']>self.config['local_prompt_cap']:raise Stop('INPUT_CONTEXT_CAP')
            if request['max_completion_tokens']!=self.config['max_output_tokens']:raise Stop('OUTPUT_CONFIG')
            s=self.summary();hold=self.request_reserve()
            if s['new_call_slots']>=self.config['batch_call_cap'] or s['batch_generation_slots']>=self.config['per_batch_call_cap']:raise Stop('BATCH_CALL_CAP')
            if s['stage_committed_nano']+hold>self.config['stage_cap_nano'] or s['project_committed_nano']+hold>self.config['project_cap_nano']:raise Stop('INSUFFICIENT_BUDGET')
            self.db.execute('INSERT INTO calls VALUES(?,?,?,?,?,?,?,?,?)',(call_id,unit,sha(request),'reserved',hold,0,encode({'request':request,'count':stats}),None,None))
            self.db.commit();return None
        except BaseException:self.db.rollback();raise
    def dispatched(self,call_id):
        self.check_window()
        changed=self.db.execute("UPDATE calls SET status='dispatched' WHERE id=? AND status='reserved'",(call_id,)).rowcount
        if changed!=1:raise Stop('DISPATCH_STATE')
        self.event('generation_dispatch',{'call_id':call_id})
    def fail(self,call_id,reason):
        row=self.db.execute('SELECT status FROM calls WHERE id=?',(call_id,)).fetchone()
        if row and row['status']=='settled' and 'TRUNCATED_RESPONSE' in str(reason):
            self.event('settled_agent_truncation',{'call_id':call_id,'reason':str(reason)});return
        if row and row['status']=='reserved':
            self.db.execute("UPDATE calls SET status='cancelled_no_dispatch',reserved=0 WHERE id=?",(call_id,))
            self.event('no_http_dispatch',{'call_id':call_id,'reason':str(reason)})
        elif row and row['status']!='settled':
            self.db.execute("UPDATE calls SET status='unknown' WHERE id=?",(call_id,))
        self.quarantine(reason)
    def settle(self,call_id,response):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            row=self.db.execute('SELECT * FROM calls WHERE id=?',(call_id,)).fetchone()
            if row['status']=='settled':
                if row['response']!=encode(response):raise Stop('RECEIPT_CHANGED')
                self.db.commit();return
            u=response.get('usage')
            if not isinstance(u,dict) or not all(integer(u.get(k)) for k in ('prompt_tokens','completion_tokens','total_tokens')) or u['total_tokens']!=u['prompt_tokens']+u['completion_tokens']:raise Stop('USAGE_MISSING_OR_INVALID')
            details=u.get('completion_tokens_details') or {};prompt=u.get('prompt_tokens_details') or {}
            if not isinstance(details,dict) or not isinstance(prompt,dict):raise Stop('USAGE_DETAILS')
            reasoning=details.get('reasoning_tokens',0);cached=prompt.get('cached_tokens',0)
            if not integer(reasoning) or reasoning>u['completion_tokens'] or not integer(cached) or cached>u['prompt_tokens']:raise Stop('USAGE_DETAILS')
            if response.get('model') not in ('api-glm-5.3-flash','GLM-5.3-Flash') or not response.get('id'):raise Stop('RESPONSE_ID_OR_MODEL')
            if any(r.get('provider_request_id')==response['id'] for r in self.h['old_receipts']+self.h['new_receipts']):raise Stop('HISTORICAL_PROVIDER_RECEIPT')
            c=self.config;cost=(u['prompt_tokens']-cached)*c['input_nano']+cached*c['cached_input_nano']+u['completion_tokens']*c['output_nano']
            self.db.execute("UPDATE calls SET status='settled',cost=?,response=?,provider_id=? WHERE id=?",(cost,encode(response),response['id'],call_id));self.db.commit()
        except BaseException:self.db.rollback();raise
        if cost>row['reserved'] or u['prompt_tokens']>c['server_input_bound'] or u['completion_tokens']>c['server_output_bound']:
            self.quarantine('COST_OR_SERVICE_BOUND_EXCEEDED');raise Stop('COST_OR_SERVICE_BOUND_EXCEEDED')

    def metadata_slot(self,kind,deadline):
        self.check_window()
        if time.time()>=deadline:raise Stop('METADATA_DEADLINE')
        rows=self.db.execute("SELECT body FROM events WHERE kind='metadata_get'").fetchall()
        current=sum(json.loads(r['body'])['batch_id']==self.batch_id for r in rows)
        if len(rows)>=self.config['max_metadata_GET'] or current>=self.config['per_batch_GET']:raise Stop('METADATA_CAP')
        self.event('metadata_get',{'kind':kind,'deadline_epoch':deadline})

    @staticmethod
    def interval(x):
        if integer(x):return (x,x)
        if not isinstance(x,dict) or not integer(x.get('lo_nano')) or not integer(x.get('hi_nano')) or not 0<=x['hi_nano']-x['lo_nano']<=1:raise Stop('BILLING_INVALID')
        return x['lo_nano'],x['hi_nano']

    def observe_preflight(self,before):
        from decimal import Decimal
        last=self.db.execute('SELECT body FROM observations ORDER BY seq DESC LIMIT 1').fetchone()
        if last:
            prior=json.loads(last['body']);previous=prior['after_balance'];lag=prior['unposted_known_usage_bound_nano']
        else:
            previous=int(Decimal(str(self.h['provider_balance_observation']['info']['spend']))*Decimal(1000000000))
            obs=self.h['posting_difference_observation'];lag=max(0,obs['new_usage_cost_nano']-obs['delta_lo_nano'])
        p0,p1=self.interval(previous);b0,b1=self.interval(before);low,high=b0-p1,b1-p0
        if max(low,0)>min(high,lag):self.quarantine('PREFLIGHT_SPEND_MISMATCH');raise Stop('PREFLIGHT_SPEND_MISMATCH')
        record={'before':before,'documented_lag_before_nano':lag,'preflight_posted_lo_nano':low,'preflight_posted_hi_nano':high,
                'remaining_known_lag_bound_nano':max(0,lag-max(0,low)),'old_holds_released_nano':0}
        self.event('batch_start_spend',record);return record

    def reconcile(self,before,after):
        starts=[json.loads(r['body']) for r in self.db.execute("SELECT body FROM events WHERE kind='batch_start_spend'") if json.loads(r['body'])['batch_id']==self.batch_id]
        if not starts or starts[-1]['before']!=before:raise Stop('BATCH_SPEND_START_REQUIRED')
        b0,b1=self.interval(before);a0,a1=self.interval(after);low,high=a0-b1,a1-b0
        s=self.summary();cost,held=s['batch_usage_cost_nano'],s['batch_held_nano'];lag=starts[-1]['remaining_known_lag_bound_nano']
        compatible=max(low,0)<=min(high,cost+held+lag)
        r={'batch_id':self.batch_id,'delta_lo_nano':low,'delta_hi_nano':high,'new_usage_cost_nano':cost,'new_held_nano':held,
           'matches_local_usage':low<=cost<=high,'compatible_with_documented_usage':compatible,'documented_prior_lag_bound_nano':lag,
           'unposted_known_usage_bound_nano':max(0,lag+cost-max(0,low-held)),
           'after_balance':after,'old_holds_released_nano':0,'invoice_verified':False,'batch_end_only':True}
        self.db.execute('INSERT INTO observations(body) VALUES(?)',(encode(r),))
        if not compatible:self.quarantine('BILLING_MISMATCH');raise Stop('BILLING_MISMATCH')
        return r

    def bind_context(self,call_id,actor,channel,stats):
        import csv
        from bootstrap import HERE
        t=stats['prompt_tokens_local'];band='0-2048' if t<=2048 else ('2049-8192' if t<=8192 else ('8193-16000' if t<=16000 else '16001-32000'))
        bounds=list(csv.DictReader((HERE/'COST_BOUNDS.csv').open()))
        match=[r for r in bounds if (r['role'],r['channel'],r['context_band'])==(actor,channel,band)]
        if match:bound=int(match[0]['proposed_1_5x_breaker_nano'])
        else:
            observed=max([int(r['max_observed_cost_nano']) for r in bounds if r['role']==actor and r['channel']==channel]+[1000000])
            bound=(max(observed,stats['prompt_tokens_local']*self.config['input_nano']+self.config['max_output_tokens']*self.config['output_nano'])*3+1)//2
        body=encode({'actor':actor,'channel':channel,'context_band':band,'cost_breaker_nano':bound,'wire_sha256':stats['wire_sha256']})
        old=self.db.execute('SELECT body FROM contexts WHERE id=?',(call_id,)).fetchone()
        if old and old['body']!=body:raise Stop('CALL_CONTEXT_CHANGED')
        if not old:self.db.execute('INSERT INTO contexts VALUES(?,?)',(call_id,body))

    def check_cost_breaker(self,call_id):
        context=self.db.execute('SELECT body FROM contexts WHERE id=?',(call_id,)).fetchone()
        row=self.db.execute('SELECT cost,status FROM calls WHERE id=?',(call_id,)).fetchone()
        if context and row['status']=='settled' and row['cost']>json.loads(context['body'])['cost_breaker_nano']:
            self.quarantine('COST_OVER_CALIBRATED_1_5X');raise Stop('COST_OVER_CALIBRATED_1_5X')
