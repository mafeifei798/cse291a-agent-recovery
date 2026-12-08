"""Bounded fixture coverage of all six batches; not 720 formal outcomes."""
import argparse,contextlib,hashlib,json
from pathlib import Path
from offline_guard import install
from protocol import config,test_permit,registration,save
from entry import run
from check_campaign import check

def main():
    p=argparse.ArgumentParser();p.add_argument('--out',type=Path,required=True);a=p.parse_args();a.out.mkdir(exist_ok=False);install()
    cfg=config();per=test_permit(cfg);reg=registration();selection={};campaign=a.out/'campaign'
    for b in reg['batches']:
        candidates=[u for u in reg['cases'] if u['batch']==b['id']]
        if b['id']=='B01':chosen=[next(u['id'] for u in candidates if u['level']==level and u['fault']==fault) for level in ('soft','soft_protected') for fault in ('N','D','U')]
        else:
            number=int(b['id'][1:]);wanted=next(u['id'] for u in candidates if u['level']==('soft' if number%2 else 'soft_protected') and u['fault']==('D' if number%2 else 'U'))
            chosen=list(dict.fromkeys([b['calibration']['source_case'],wanted]))
        selection[b['id']]=chosen
    with (a.out/'RUN.log').open('w') as log,contextlib.redirect_stdout(log):
        run(campaign,'B01',cfg,per,fixture=True,pause_after=8,fixture_cases=selection['B01'])
        first=json.loads((campaign/'batches/B01/STATUS.json').read_text());assert first['paused']
        frozen={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in (campaign/'batches/B01').rglob('*') if p.is_file() and any(name in str(p) for name in ('/prefix/','/FULL/','/SELF_REPAIR/','/CONSERVATIVE/','/CUTOFF/','/H2-B01-CLEAN-1/','/H2-B01-CLEAN-2/','/H2-B01-VERIFY/'))}
        for b in reg['batches']:
            run(campaign,b['id'],cfg,per,fixture=True,resume=b['id']=='B01',fixture_cases=selection[b['id']])
        assert all(hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest for name,digest in frozen.items())
        proof=check(campaign);assert proof['executed_recovery_branches']==64 and proof['completed_batches']==6 and proof['exact_request_calibrations']==6
    save(campaign/'FIXTURE_SELECTION.json',{'fixture_only':True,'case_ids':selection,'formal_cases_registered':180,'not_the_formal_matrix':True})
    save(a.out/'INDEPENDENT_CHECK.json',proof)
    save(a.out/'STATUS.json',{'passed':True,'preserved_completed_files':len(frozen),'selected_fixture_cases':16,'recovery_branches':64,'registered_branches':720,
                            'full_formal_matrix_run':False,'real_API':0,'real_GET':0,'DataHub_started':False,'native_PostgreSQL_started':False})
    print(json.dumps({'passed':True,'fixture_branches':64,'full_formal_matrix_run':False}))
if __name__=='__main__':main()
