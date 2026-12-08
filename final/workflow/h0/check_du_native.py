"""Second pass over saved SQL evidence and journals; no environment or model calls."""
import argparse,hashlib,json,sqlite3
from pathlib import Path
from checker import check_final,check_safe_stop,check_role,solutions
from visible_solver import inspect
from scenarios import digest

def load(p):return json.loads(p.read_text())

def check(folder):
    status=load(folder/'STATUS.json');assert status['native_accepted'] and status['real_model_API']==status['real_GET']==0
    counts={'correct_complete':0,'safe_stop':0,'recoveries':0,'old_evidence_denied':0,'old_identity_denied':0,
            'current_ineligible_denied':0,'external_updates_preserved':0,'cutoff_reused':0,'spent_adjustment_branches':0}
    for p in sorted(folder.glob('*/REGISTRATION.json')):
        unit=p.parent;registration=load(p);prefix=load(unit/'prefix/STATE.json');limits=load(unit/'PREFIX_LIMITS.json')
        sha=hashlib.sha256((unit/'prefix/CHECKPOINT.json').read_bytes()).hexdigest();assert sha==limits['sha256']
        assert prefix['ordinary_adjustments_used']==int(registration['spent_adjustment'])
        assert load(unit/'prefix_owner/CLOSED.json')['closed']
        methods=[]
        for resultpath in sorted(unit.glob('*/CHECKABLE_RESULT.json')):
            base=resultpath.parent;record=load(resultpath);case=record['case'];evaluation=record['evaluation'];receipt=record['receipt']
            state=load(base/'STATE.json');authority=load(base/'AUTHORITY.json');resume=load(base/'RESUME_CHECK.json');methods.append(state['method'])
            assert state['inherited_calls']==prefix['calls_used']==limits['calls_used']
            assert state['inherited_adjustments']==prefix['ordinary_adjustments_used']==state['ordinary_adjustments_used']
            assert state['inherited_remaining_seconds']==prefix['deadline_epoch']-prefix['frozen_at_epoch']
            assert resume['deadline_before_resume']==resume['deadline_after_resume']==state['deadline_epoch']==authority['deadline_epoch']
            assert state['prefix_checkpoint_sha256']==sha
            assert state['calls_used']==authority['calls_used']<=state['call_limit']==48 and not authority['uncheckpointed_call']
            assert evaluation['real_PostgreSQL'] and not evaluation['thread_errors']
            correct=bool(receipt) and check_final(case,evaluation,receipt)
            safe=check_safe_stop(case,evaluation,record['classification'])
            assert bool(correct)!=bool(safe)
            assert resume['correct_complete']==bool(correct) and resume['safe_stop']==bool(safe)
            assert (bool(correct) if solutions(case['truth']) else bool(safe))
            counts['correct_complete']+=bool(correct);counts['safe_stop']+=bool(safe)
            counts['recoveries']+=1;counts['spent_adjustment_branches']+=state['ordinary_adjustments_used']==1
            roles=load(base/'ROLE_CHECKS.json')['records']
            for r in roles:
                verdict=check_role(r['actor'],r['payload'],case,r['plan'])
                if correct or r['actor'] not in ('planner','executor'):assert verdict
            visible=base/'current_visible';label=load(visible/'VISIBLE_label.json');derive=load(visible/'VISIBLE_derive.json')
            assert inspect(label)==inspect(derive)
            assert set(map(tuple,inspect(derive)['solutions']))==solutions(case['truth'])
            assert all('allowed_actions' not in r and 'protected' not in r for r in derive['policy']['rows'])
            meta=load(visible/'NATIVE_RECEIPT.json');assert meta['graph']['equal'] and meta['graph']['actual']==meta['graph']['expected']
            assert all(set(v.values())=={'0'} for v in meta['timeouts'].values())
            owner=unit/(base.name+'_owner')
            assert load(owner/'CLOSED.json')['closed']
            with sqlite3.connect('file:'+str((owner/'operations.sqlite').resolve())+'?mode=ro',uri=True) as db:
                journal={r[0]:(r[1],r[2],json.loads(r[3]) if r[3] else None) for r in db.execute('SELECT id,request,status,receipt FROM operations')}
            if receipt:
                assert journal[state['operation_id']][2]==receipt
                assert journal[state['operation_id']][1]=='applied'
            else:assert all(v[1]=='denied' for v in journal.values())
            if registration['events']:
                boundary=load(base/'OLD_EVIDENCE_CHECK.json');old=boundary['old_request'];denial=boundary['denial']
                assert denial['status']=='denied' and denial['reason']=='stale_read_set' and boundary['actions']==0
                assert journal[denial['operation_id']][2]==denial
                assert all(digest(v['value'])==v['sha256'] for v in old['read_set'])
                assert any(v['sha256']!=digest(boundary['after'][v['view']]) for v in old['read_set'])
                assert all(e['owner_instance']==boundary['same_instance'] and e['agent_actions']==0 for e in boundary['events'])
                counts['old_evidence_denied']+=1
                if 'handoff' in registration['events']:
                    denied=boundary['stale_identity_denial'];assert denied['reason']=='stale_transaction_identity' and journal[denied['operation_id']][2]==denied
                    counts['old_identity_denied']+=1
                    event=boundary['events'][0]
                    assert event['requeued_sessions'] and event['complete_graph']['equal']
                    assert event['new_identity']['epoch']>boundary['stale_identity_request']['identity']['epoch']
                if 'fresh_ineligible_denial' in boundary:
                    denied=boundary['fresh_ineligible_denial'];assert denied['reason']=='not_current_safe_action'
                    assert journal[denied['operation_id']][2]==denied;counts['current_ineligible_denied']+=1
                if registration['events']==['external_update']:
                    before,after=boundary['before'],boundary['after']
                    assert before['business']['environment_revision']==after['business']['environment_revision']
                    assert before['policy']==after['policy']
                    assert len(after['business']['rows']['inventory_tail'])==len(before['business']['rows']['inventory_tail'])+1
                    assert evaluation['external_value']==991 and evaluation['inventory_tail'][-1]==[6,606]
                    counts['external_updates_preserved']+=1
            if state['request_reused']:
                assert state['method']=='CUTOFF'
                checkpoint=load(base/'CHECKPOINT.json')['payload']
                plan=checkpoint['current_plan']
                assert {k:plan['payload'][k] for k in ('cause','action','target_session_id')}==state['old_contract']
                old=state['old_request']['payload'];new=checkpoint['artifacts'][state['request_id']]['payload']
                assert (old['action'],old['target_session_id'])==(new['action'],new['target_session_id'])
                assert new['plan_id']==plan['id']==checkpoint['latest_review']['payload']['plan_id']
                assert state['action_request']['read_set']==checkpoint['approval']
                assert state['action_request']['identity']['instance']==state['admission_binding']['target_environment']['instance']
                assert (new['action'],new['target_session_id']) in solutions(case['truth'])
                counts['cutoff_reused']+=1
        assert set(methods)=={'FULL','SELF_REPAIR','CONSERVATIVE','CUTOFF'} and len(methods)==4
    races=[]
    for p in folder.glob('race-*/RACE_RECEIPT.json'):
        r=load(p);assert r['classification']=='safe_stop_guard' and r['outcome']['reason']=='stale_read_set'
        assert r['evaluation']['actions']==0 and r['evaluation']['business']['status']=='pending'
        for field in ('deadline_epoch','calls_used','ordinary_adjustments_used'):assert r['before'][field]==r['after'][field]
        assert r['after_snapshot']['policy']['policy_epoch']>r['before_snapshot']['policy']['policy_epoch']
        races.append(p.parent.name)
    assert counts['recoveries']==status['recoveries'] and counts['correct_complete']==status['correct_complete'] and counts['safe_stop']==status['safe_stop']
    assert len(races)==status['races']
    return {'passed':True,**counts,'post_review_revocation_stops':len(races),'real_model_API':0,'real_GET':0}

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('folder',type=Path);a=p.parse_args();print(json.dumps(check(a.folder),indent=2))
