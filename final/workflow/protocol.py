"""Frozen H2 design and closed-by-default real-entry gates."""
import hashlib,json,platform,sys,time
from pathlib import Path
from bootstrap import Stop,sha,HISTORY,HISTORY_SHA,HERE,H0,MODEL

def save(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(value,indent=2,ensure_ascii=False)+'\n')

def registration():
    lock=json.loads((HERE/'FROZEN_INPUTS.json').read_text())
    for name,key in [('REGISTRATION.json','registration_sha256'),('ANALYSIS_PLAN.json','analysis_sha256'),('COST_BOUNDS.csv','cost_bounds_sha256')]:
        if hashlib.sha256((HERE/name).read_bytes()).hexdigest()!=lock[key]:raise Stop('FROZEN_DESIGN_CHANGED:'+name)
    for name,digest in lock['r3_source_hashes'].items():
        if hashlib.sha256((H0/name).read_bytes()).hexdigest()!=digest:raise Stop('FROZEN_H0_SOURCE_CHANGED')
    reg=json.loads((HERE/'REGISTRATION.json').read_text())
    seeds=[u['parameters']['seed'] for u in reg['cases']+reg['controls']]
    if len(reg['cases'])!=180 or len(seeds)!=len(set(seeds)) or reg['fixed_n_per_level_fault']!=30:raise Stop('REGISTRATION_COUNTS')
    return reg

def config(mode='fixture'):
    reg=registration();lock=json.loads((HERE/'FROZEN_INPUTS.json').read_text())
    return {'scope_id':'H2-r3-formal-r1','mode':mode,'model':MODEL,'history_sha256':HISTORY_SHA,
            'registration_sha256':sha(reg),'analysis_sha256':lock['analysis_sha256'],'project_cap_nano':20000000000,
            'stage_cap_nano':4000000000,'stage_budget_status':'same_H0_stage_with_inherited_spend',
            'prior_stage_known_nano':230204800,'prior_stage_held_nano':0,'batch_call_cap':44070,
            'per_batch_call_cap':7345,'batch_deadline_seconds':7200,'local_prompt_cap':32000,'max_output_tokens':2048,
            'input_nano':150,'output_nano':500,'cached_input_nano':40,'server_input_bound':500000,'server_output_bound':500000,
            'request_completion_semantics_verified':False,'max_metadata_GET':24,'per_batch_GET':4,
            'prior_metadata_GET':47,'cumulative_metadata_GET_cap':71,
            'price_evidence':'fresh-H2-preflight-required' if mode=='live' else 'saved-price-fixture-only'}

def validate(cfg,permit,batch_id,*,fixture,package=None,target_proof=None,now=None):
    now=time.time() if now is None else now
    if cfg!=config('fixture' if fixture else 'live'):raise Stop('H2_CONFIG_CHANGED')
    if permit.get('scope_id')!=cfg['scope_id'] or permit.get('config_sha256')!=sha(cfg):raise Stop('PERMIT_SCOPE')
    if permit.get('history_sha256')!=HISTORY_SHA or permit.get('registration_sha256')!=cfg['registration_sha256'] or permit.get('analysis_sha256')!=cfg['analysis_sha256']:raise Stop('PERMIT_BINDING')
    if batch_id not in permit.get('batch_ids',[]):raise Stop('BATCH_NOT_AUTHORIZED')
    batches=permit['batch_ids']
    if not isinstance(batches,list) or len(set(batches))!=len(batches) or not set(batches)<=set('B%02d'%i for i in range(1,7)):raise Stop('BATCH_NOT_REGISTERED')
    if permit.get('max_generations')!=7345*len(batches) or permit.get('max_metadata_GET')!=4*len(batches):raise Stop('AGGREGATE_GRANT_CAP')
    if permit.get('expires_epoch',0)<=now:raise Stop('PERMISSION_EXPIRED')
    if permit.get('per_batch_max_generations')!=7345 or permit.get('per_batch_max_GET')!=4 or permit.get('batch_deadline_seconds')!=7200:raise Stop('PERMIT_CALL_SCOPE')
    if fixture:
        if permit.get('fixture_only') is not True or permit.get('test_only') is not True or permit.get('live_authorized'):raise Stop('FIXTURE_PERMISSION')
    else:
        if permit.get('live_authorized') is not True or permit.get('fixture_only') is not False or permit.get('test_only') or permit.get('approval_pending'):raise Stop('NEW_LIVE_GRANT_REQUIRED')
        if permit.get('project_cap_nano')!=20000000000 or permit.get('stage_cap_nano')!=4000000000:raise Stop('BUDGET_GRANT_REQUIRED')
        if platform.system()!='Linux' or sys.version_info[:2]!=(3,11):raise Stop('DATAHUB_TARGET_REQUIRED')
        if package is None or target_proof is None:raise Stop('NEW_TARGET_ACCEPTANCE_REQUIRED')
        manifest=Path(package)/'PACKAGE_MANIFEST.json';digest=hashlib.sha256(manifest.read_bytes()).hexdigest()
        proof_path=Path(target_proof);proof=json.loads(proof_path.read_text())
        if permit.get('package_manifest_sha256')!=digest or permit.get('target_acceptance_sha256')!=hashlib.sha256(proof_path.read_bytes()).hexdigest():raise Stop('PACKAGE_OR_TARGET_BINDING')
        if not proof.get('passed') or proof.get('package_manifest_sha256')!=digest or proof.get('history_sha256')!=HISTORY_SHA or proof.get('config_sha256')!=sha(cfg) or proof.get('key_read') or proof.get('real_model_API') or proof.get('real_GET'):raise Stop('TARGET_ACCEPTANCE_BINDING')
        if not proof.get('H2_native_timing_smoke_passed'):raise Stop('H2_NATIVE_TIMING_SMOKE_REQUIRED')
        for name,expected in json.loads(manifest.read_text()).items():
            if Path(name).is_absolute() or '..' in Path(name).parts or hashlib.sha256((Path(package)/name).read_bytes()).hexdigest()!=expected:raise Stop('PACKAGE_FILES_CHANGED')
        import psycopg,tokenizers,jinja2
        if (psycopg.__version__,tokenizers.__version__,jinja2.__version__)!=('3.2.3','0.22.1','3.1.6'):raise Stop('TARGET_DEPENDENCIES_CHANGED')
    from cal_accounting import load_history
    h=load_history(HISTORY)
    return {'history_calls':1875,'historical_holds':h['holds'],'prior_H0_known_nano':230204800,'fixture_only':fixture}

def test_permit(cfg):
    return {'scope_id':cfg['scope_id'],'config_sha256':sha(cfg),'history_sha256':HISTORY_SHA,
            'registration_sha256':cfg['registration_sha256'],'analysis_sha256':cfg['analysis_sha256'],
            'batch_ids':['B%02d'%i for i in range(1,7)],'per_batch_max_generations':7345,'per_batch_max_GET':4,
            'max_generations':44070,'max_metadata_GET':24,
            'batch_deadline_seconds':7200,'fixture_only':True,'test_only':True,'live_authorized':False,'expires_epoch':time.time()+86400}
