"""Read-only H2 checker: full wire counts, money, paired state and client events."""
import argparse,collections,hashlib,json,sqlite3
from pathlib import Path
from bootstrap import HISTORY,HERE,sha,counter,h0
from cal_accounting import load_history
from protocol import registration,config,save
from checker import check_final
from wait_metrics import measure
from role_check import score_roles

def check(root):
    root=Path(root);db=sqlite3.connect('file:'+str((root/'campaign.sqlite').resolve())+'?mode=ro',uri=True);db.row_factory=sqlite3.Row
    h=load_history(HISTORY);binding=json.loads(db.execute('SELECT body FROM meta WHERE id=1').fetchone()[0]);cfg=binding['config']
    assert cfg==config(cfg['mode']) and binding['history_calls']==1875
    seal=HERE/'ENTRY_FREEZE.json';sealed=seal.exists() and binding.get('entry_freeze_sha256')==hashlib.sha256(seal.read_bytes()).hexdigest()
    assert sealed or cfg['mode']=='fixture'
    history={r['call_id']:r for r in h['old_receipts']+h['new_receipts']}
    stored={r['id']:json.loads(r['body']) for r in db.execute('SELECT * FROM history')};assert stored==history
    contexts={r['id']:json.loads(r['body']) for r in db.execute('SELECT * FROM contexts')}
    files={p.name.removesuffix('.request.json'):p for p in root.rglob('*.request.json')}
    for p in root.rglob('request.json'):files[p.parent.name+'.llm.1']=p
    costs=0;held=0;requests=0;settled=0;provider_ids=set()
    for r in db.execute('SELECT * FROM calls'):
        assert r['id'] not in history
        body=json.loads(r['body']);wire=body['request'];count=counter().count(wire)
        assert count==body['count'] and sha(wire)==r['request_sha'] and count['prompt_tokens_local']<=32000
        assert not count['input_messages_dropped'] and not count['input_messages_truncated']
        assert wire['temperature']==0 and wire['max_completion_tokens']==2048
        if r['status']!='cancelled_no_dispatch':
            assert r['id'] in files
            saved=json.loads(files[r['id']].read_text());assert saved['wire']==wire and saved['count']==count;requests+=1
        if r['status']=='settled':
            answer=json.loads(r['response']);u=answer['usage'];assert u['total_tokens']==u['prompt_tokens']+u['completion_tokens']
            cached=(u.get('prompt_tokens_details') or {}).get('cached_tokens',0)
            assert 0<=cached<=u['prompt_tokens'];reasoning=(u.get('completion_tokens_details') or {}).get('reasoning_tokens',0);assert 0<=reasoning<=u['completion_tokens']
            price=(u['prompt_tokens']-cached)*150+cached*40+u['completion_tokens']*500
            assert price==r['cost']<=r['reserved'];costs+=price;settled+=1
            assert r['provider_id']==answer['id'] and answer['id'] not in provider_ids;provider_ids.add(answer['id'])
            p=files[r['id']];response=p.with_name('response.json' if p.name=='request.json' else p.name.replace('.request.json','.response.json'))
            assert json.loads(response.read_text())==answer
        elif r['status']!='cancelled_no_dispatch':held+=r['reserved']
    branches=collections.Counter();classes=collections.Counter();complete_batches=0;calibrations=0;native_wait=0;fixture_wait=0
    reg=registration();units={u['id']:u for u in reg['cases']};ordinary=0;prefixes=0;all_methods=set()
    for batch in reg['batches']:
        dest=root/'batches'/batch['id']
        if not (dest/'STATUS.json').exists():continue
        status=json.loads((dest/'STATUS.json').read_text());records=json.loads((dest/'UNIT_RECEIPTS.json').read_text());complete_batches+=status['complete']
        window=db.execute('SELECT * FROM batch_scopes WHERE id=?',(batch['id'],)).fetchone();assert window['deadline']==status['batch_deadline_epoch']
        meta=[json.loads(r['body']) for r in db.execute("SELECT body FROM events WHERE kind='metadata_get'") if json.loads(r['body'])['batch_id']==batch['id']]
        assert len(meta)<=4 and (not status['complete'] or len(meta)==4)
        for uid,row in records.items():
            classes[row['classification']]+=1
            if uid.endswith('-PREFIX'):
                prefixes+=1
                if row['classification']=='frozen':
                    p=dest/uid.removesuffix('-PREFIX')/'prefix';snap=json.loads((p/'CHECKPOINT.json').read_text());state=json.loads((p/'STATE.json').read_text())
                    assert sha(snap)==row['checkpoint_sha256'] and state['calls_used']==row['calls_used']
                    assert state['deadline_epoch']-state['frozen_at_epoch']==row['remaining_seconds']
                    if state.get('request_id'):
                        payload=snap['payload'];request=payload['artifacts'][state['request_id']]['payload'];plan=payload['current_plan']
                        assert request['plan_id']==plan['id']==payload['latest_review']['payload']['plan_id']
                        assert (request['action'],request['target_session_id'])==(plan['payload']['action'],plan['payload']['target_session_id'])
                continue
            if uid.endswith('-CAL'):
                if row['classification']=='calibration_complete':
                    calibrations+=1;source=db.execute('SELECT * FROM calls WHERE id=?',(row['source_call_id'],)).fetchone()
                    cal=db.execute('SELECT * FROM calls WHERE id=?',(uid+'.llm.1',)).fetchone()
                    assert source['request_sha']==cal['request_sha']==row['request_sha256'] and not row['decision_state_changed'] and row['new_calls']==1
                continue
            method=next((m for m in reg['methods'] if uid.endswith('-'+m)),None)
            if method:
                cid=uid.removesuffix('-'+method);unit=units[cid];folder=dest/cid/method
                ordinary+=1;branches[(unit['level'],unit['fault'],method)]+=1;all_methods.add(method)
                if row['classification']=='not_reached_recovery_checkpoint':
                    assert not row['correct_complete'];continue
                limits=records[cid+'-PREFIX'];state=json.loads((folder/'STATE.json').read_text());authority=json.loads((folder/'AUTHORITY.json').read_text())
                assert state['inherited_calls']==limits['calls_used'] and state['inherited_remaining_seconds']==limits['remaining_seconds']
                assert state['calls_used']==authority['calls_used']==row['calls_used']<=48
                assert state['ordinary_adjustments_used']==row['ordinary_adjustments_used']<=1
                assert state['inherited_adjustments']==limits['ordinary_adjustments_used']
                assert state['deadline_epoch']==authority['deadline_epoch']==row['deadline_epoch']
                if row['request_reused']:
                    snap=json.loads((folder/'CHECKPOINT.json').read_text())['payload'];assert method=='CUTOFF'
                    assert h0.unified.contract(snap['current_plan']['payload'])==state['old_contract']
                    request=snap['artifacts'][state['request_id']];assert request['adopted_from']==state['old_request']['id']
                    assert request['payload']['plan_id']==snap['current_plan']['id']==snap['latest_review']['payload']['plan_id']
            else:folder=dest/uid
            if row['classification'] in ('started','infrastructure_failure'):continue
            record=json.loads((folder/'CHECKABLE_RESULT.json').read_text());correct=bool(record['receipt']) and check_final(record['case'],record['evaluation'],record['receipt'])
            assert row['correct_complete']==correct
            assert row['real_PostgreSQL']==record['evaluation']['real_PostgreSQL']
            if row['classification']=='safe_stop':assert not correct and row['engine_classification'].startswith('safe_stop')
            if 'clients' in [p.name for p in folder.iterdir()]:
                receipt=json.loads((folder/'clients/CLIENT_RECEIPT.json').read_text());events=[json.loads(t) for t in (folder/'clients/CLIENT_EVENTS.jsonl').read_text().splitlines()]
                metric=measure(events,receipt['metric']['barrier_ns'],receipt['metric']['end_ns'],5000000000)
                assert metric==receipt['metric']==row['client_wait'] and metric['end_ns']-metric['barrier_ns']==30000000000
                assert receipt['cleanup_started_ns']>=metric['end_ns']
                if row['waiting_fixture_only']:fixture_wait+=1;assert receipt['fixture_only']
                else:
                    native_wait+=1;assert not receipt.get('fixture_only') and row['real_PostgreSQL']
                    binding=json.loads((folder.with_name(folder.name+'_owner')/'OBSERVABILITY.json').read_text())
                    assert receipt['client_pid']!=binding['owner_pid']
                    assert all(event['client_process_pid']==receipt['client_pid'] for event in events)
            checkpoint=json.loads((folder/'CHECKPOINT.json').read_text())['payload']
            assert score_roles(checkpoint,record['case'])==json.loads((folder/'ROLE_CHECKS.json').read_text())
            journal=folder.with_name(folder.name+'_owner')/'operations.sqlite'
            connection=sqlite3.connect('file:'+str(journal.resolve())+'?mode=ro',uri=True)
            effects=connection.execute("SELECT count(*) FROM operations WHERE status='applied'").fetchone()[0];connection.close()
            assert effects==record['evaluation']['actions'] and row['duplicate_effects']==0
    if ordinary:assert all_methods==set(reg['methods'])
    total=db.execute('SELECT count(*) FROM calls').fetchone()[0];db.close()
    return {'passed':True,'sealed_entry_code_matches':sealed,'registered_cases':180,'registered_branches':720,'fixed_n_per_level_fault':30,'executed_prefixes':prefixes,
            'executed_recovery_branches':ordinary,'executed_branches_by_cell_method':{'/'.join(k):v for k,v in sorted(branches.items())},
            'completed_batches':complete_batches,'classifications':dict(classes),'exact_request_calibrations':calibrations,
            'requests_independently_counted':requests,'settled_calls':settled,'new_slots':total,'new_usage_cost_nano':costs,'new_held_nano':held,
            'history_calls':1875,'three_holds_unchanged':h['holds'],'historical_known_nano':h['known_project_nano'],
            'inherited_H0_known_nano':h['H0_known_nano'],'fixture_client_journals':fixture_wait,'native_client_journals':native_wait,
            'real_model_API':0 if cfg['mode']=='fixture' else requests,'real_GET':0 if cfg['mode']=='fixture' else None,
            'fixture_results_are_formal_evidence':False,'invoice_verified':False}

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('campaign',type=Path);p.add_argument('--out',type=Path);a=p.parse_args();r=check(a.campaign)
    if a.out:save(a.out,r)
    print(json.dumps(r,indent=2))
