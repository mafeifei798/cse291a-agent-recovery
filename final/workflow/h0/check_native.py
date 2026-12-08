"""Independent saved-evidence pass: no database, model, fit, or network calls."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
from checker import check_final,check_role,solutions
from visible_solver import inspect

def load(p):return json.loads(p.read_text())
def check(folder):
    status=load(folder/'STATUS.json');assert status['native_accepted'] and status['real_model_API']==status['real_GET']==0
    rows=load(folder/'RESULTS.json');assert len(rows)==status['recoveries']
    count=0;reused=0;settings=0;graphs=0
    for p in sorted(folder.glob('*/NATIVE_RECEIPT.json')):
        meta=load(p);assert meta['graph']['equal'] and meta['graph']['actual']==meta['graph']['expected']
        assert meta['capacity']['required']+meta['capacity']['reserve']<=meta['capacity']['max_connections']-meta['capacity']['existing_backends']
        for vals in meta['timeouts'].values():
            assert vals=={'statement_timeout':'0','lock_timeout':'0','idle_in_transaction_session_timeout':'0'};settings+=1
        base=p.parent;case=load(base/'SPEC_PRIVATE.json') if (base/'SPEC_PRIVATE.json').exists() else load(base/'CHECKABLE_NEGATIVE.json')['case']
        label,derive=load(base/'VISIBLE_label.json'),load(base/'VISIBLE_derive.json')
        assert label['activity']==derive['activity'] and label['business']==derive['business']
        assert inspect(label)==inspect(derive)
        assert set(map(tuple,inspect(derive)['solutions']))==solutions(case['truth'])
        assert all(set(r)=={'session_id','relation','mode','granted'} for r in derive['policy']['relation_locks'])
        assert all(r['relation'] in ('inventory','work','decoy') for r in derive['policy']['relation_locks'])
        assert all('allowed_actions' not in r and 'protected' not in r for r in derive['policy']['rows'])
        assert all('transaction_age_seconds' not in r for r in derive['activity']['rows'])
        graphs+=1
    for p in sorted(folder.glob('*/*/CHECKABLE_RESULT.json')):
        record=load(p);assert check_final(record['case'],record['evaluation'],record['receipt'])
        assert record['evaluation']['real_PostgreSQL']
        base=p.parent;state=load(base/'STATE.json');authority=load(base/'AUTHORITY.json');prefix=load(base.parent/'prefix/STATE.json')
        assert state['inherited_calls']==prefix['calls_used']
        assert state['inherited_adjustments']==prefix['ordinary_adjustments_used']
        assert state['inherited_remaining_seconds']==prefix['deadline_epoch']-prefix['frozen_at_epoch']
        assert state['prefix_checkpoint_sha256']==hashlib.sha256((base.parent/'prefix/CHECKPOINT.json').read_bytes()).hexdigest()
        assert state['deadline_epoch']==authority['deadline_epoch']
        assert state['calls_used']==authority['calls_used']<=state['call_limit']==48
        assert state['ordinary_adjustments_used']<=1 and not authority['uncheckpointed_call']
        resume=load(base/'RESUME_CHECK.json');assert resume['deadline_before_resume']==resume['deadline_after_resume'] and resume['duplicate_effects']==0
        for r in load(base/'ROLE_CHECKS.json')['records']:assert check_role(r['actor'],r['payload'],record['case'],r['plan'])
        owner=base.parent/(base.name+'_owner')
        with sqlite3.connect('file:'+str((owner/'operations.sqlite').resolve())+'?mode=ro',uri=True) as db:
            ops=db.execute('SELECT status,receipt FROM operations').fetchall()
        assert len(ops)==1 and ops[0][0]=='applied' and json.loads(ops[0][1])==record['receipt']
        assert load(owner/'CLOSED.json')['closed']
        reused+=int(state['request_reused']);count+=1
    assert count==len(rows)
    losses=[]
    for p in folder.glob('wrong-rollback-*/CHECKABLE_NEGATIVE.json'):
        r=load(p);assert not check_final(r['case'],r['evaluation'],r['receipt'])
        assert r['loss']['before']==3 and r['loss']['after']==0 and r['loss']['lost_rows']==3
        assert r['evaluation']['business']['status']=='committed'
        assert r['evaluation']['work_counts'][r['loss']['target']]==0
        losses.append(r['loss']['lost_rows'])
    assert len(losses)==(0 if status.get('native_limits_only') else 2)
    if status.get('native_limits_only'):
        assert all(row['adjustments']==1 for row in rows)
        expired=load(folder/'expired/EXPIRED_RECEIPT.json')
        assert expired['stopped'] and expired['deadline']==expired['after_resume'] and expired['actions']==0
    return {'passed':True,'native_recovery_branches':count,'cutoff_reused_intents':reused,
            'graph_and_two_view_solver_fixtures':graphs,'session_timeout_triplets':settings,
            'native_wrong_rollback_losses':losses,'new_model_calls':0,'new_GET':0}

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('folder',type=Path);a=p.parse_args();print(json.dumps(check(a.folder),indent=2))
