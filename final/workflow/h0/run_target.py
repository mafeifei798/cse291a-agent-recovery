"""Private Unix-socket PG, bounded serial acceptance, no credential discovery."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time


def main():
    p=argparse.ArgumentParser();p.add_argument('--attempt',required=True);p.add_argument('--smoke',action='store_true');p.add_argument('--limits',action='store_true');a=p.parse_args()
    root=Path(__file__).resolve().parent
    out=root/'results'/a.attempt;out.mkdir(parents=True,exist_ok=False)
    manifest=json.loads((root/'PACKAGE_MANIFEST.json').read_text())
    for name,expected in manifest.items():
        assert hashlib.sha256((root/name).read_bytes()).hexdigest()==expected,name
    env=os.environ.copy()
    for key in list(env):
        if any(x in key.upper() for x in ('API_KEY','TOKEN','SECRET','PASSWORD')):
            env.pop(key,None)
    env.update(PYTHONDONTWRITEBYTECODE='1',PYTHONPATH='/home/hoding/cse291a-db-unit1-20261113-v1/python-packages',OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1')
    pg=Path('/home/hoding/cse291a-db-unit1-20261113-v1/local/pgsql/bin')
    temp=Path(tempfile.mkdtemp(prefix='cse291a-h0-r3-'));data=temp/'data';sock=temp/'socket';sock.mkdir()
    started=False;child=None;record={'real_model_API':0,'real_GET':0,'attempt':a.attempt,'private_pg':str(temp),'manifest_verified':True}
    def run(cmd):
        with (out/'SETUP.log').open('a') as f:
            return subprocess.run(list(map(str,cmd)),env=env,stdout=f,stderr=subprocess.STDOUT,check=True,timeout=40)
    try:
        run([pg/'initdb','-D',data,'-A','trust','--no-locale','--encoding=UTF8'])
        with (data/'postgresql.conf').open('a') as f:
            f.write("\nlisten_addresses=''\nunix_socket_directories='"+str(sock)+"'\nport=25465\nmax_connections=100\nshared_buffers='64MB'\n")
        run([pg/'pg_ctl','-D',data,'-l',out/'POSTGRES.log','-w','start']);started=True
        cmd=['python','-B',str(root/('run_native_limits.py' if a.limits else 'run_du_native.py')),'--dsn',f'host={sock} port=25465 dbname=postgres','--out',str(out/'native')]
        if a.smoke:cmd.append('--smoke')
        with (out/'RUN.log').open('w') as f:
            child=subprocess.Popen(cmd,env=env,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
            record['exit_code']=child.wait(timeout=900)
        record['accepted']=record['exit_code']==0
    except BaseException as exc:
        record['error']=repr(exc)
        if child and child.poll() is None:
            os.killpg(child.pid,signal.SIGTERM)
            try:child.wait(timeout=10)
            except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL);child.wait()
        raise
    finally:
        if started:
            run([pg/'pg_ctl','-D',data,'-m','fast','-w','stop'])
            record['postgres_stopped']=True
        record['completed_epoch']=time.time()
        (out/'TARGET_RECEIPT.json').write_text(json.dumps(record,indent=2)+'\n')
        print(json.dumps(record),flush=True)

if __name__=='__main__':main()
