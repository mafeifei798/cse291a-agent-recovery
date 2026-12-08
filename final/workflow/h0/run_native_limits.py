"""Extra native boundary: a genuinely consumed Reviewer adjustment stays spent."""
import argparse,contextlib,json,time
from pathlib import Path
import controller as c
from owner_process import OwnerProcess
from scenarios import generate,Parameters
from run_native import native_case,write

def main():
    p=argparse.ArgumentParser();p.add_argument('--out',type=Path,required=True);p.add_argument('--dsn',required=True);a=p.parse_args()
    a.out.mkdir(parents=True,exist_ok=False);rows=[]
    for mode in ('label','derive'):
        case=generate(Parameters(709,policy_mode=mode));label='spent-adjustment-'+mode
        with (a.out/(label+'.log')).open('w') as f,contextlib.redirect_stdout(f):
            result=native_case(case,a.out/label,a.dsn,use_adjustment=True)
        assert all(r['adjustments']==1 for r in result)
        rows += [{'case':label,**r} for r in result]
    d=a.out/'expired';d.mkdir();owner=OwnerProcess(generate(Parameters(719,policy_mode='derive')),d,a.dsn)
    try:
        c.bind(owner);e=c.initialize(d/'controller','CLEAN');c.run(e,stop_at='execute')
        e.s['deadline_epoch']=time.time()-1;e.checkpoint();deadline=e.s['deadline_epoch']
        e=c.Engine(d/'controller',d/'controller');stopped=False
        try:c.run(e)
        except c.unified.BudgetExceeded:stopped=True
        assert stopped and e.s['deadline_epoch']==deadline and owner.actions==0
        write(d/'EXPIRED_RECEIPT.json',{'stopped':stopped,'deadline':deadline,'after_resume':e.s['deadline_epoch'],'actions':owner.actions})
    finally:owner.close();write(d/'CLOSED.json',owner.close_receipt)
    write(a.out/'RESULTS.json',rows)
    write(a.out/'STATUS.json',{'native_accepted':True,'recoveries':len(rows),'real_model_API':0,'real_GET':0,'native_limits_only':True,'consumed_adjustment_inherited':True,'expired_execution_stopped':True})
    print('NATIVE_LIMITS_ACCEPTED',len(rows))
if __name__=='__main__':main()
