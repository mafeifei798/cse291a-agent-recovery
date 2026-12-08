"""Independent read-only PostgreSQL clients; receipt times are client-owned."""
import json,multiprocessing as mp,os,threading,time,traceback
from pathlib import Path
from wait_metrics import measure

INITIAL_CLIENTS=2
ARRIVAL_OFFSETS=(1.0,3.0,5.0)
WINDOW_SECONDS=30.0
SLO_SECONDS=5.0

def worker(pipe,dsn,schema,journal):
    from offline_guard import install
    install()
    import psycopg
    from psycopg import sql
    connections=[];threads=[];lock=threading.Lock();start_events=[];closed_window=threading.Event()
    log=Path(journal);log.parent.mkdir(parents=True,exist_ok=True);log.touch(exist_ok=False)
    def record(event):
        event['client_process_pid']=os.getpid()
        with lock:
            with log.open('a') as f:f.write(json.dumps(event)+'\n');f.flush();os.fsync(f.fileno())
    def query(index,due=None):
        if due is not None:
            remaining=(due-time.monotonic_ns())/1e9
            if remaining>0:time.sleep(remaining) # fixed arrival schedule, not added Agent work
        start=time.monotonic_ns();record({'request_id':str(index),'kind':'started','mono_ns':start})
        start_events[index].set()
        if closed_window.is_set():
            record({'request_id':str(index),'kind':'failed','mono_ns':time.monotonic_ns(),'error':'arrival_after_window_no_query'})
            return
        try:
            row=connections[index].execute(sql.SQL('SELECT stock FROM {}.inventory WHERE item_id=1').format(sql.Identifier(schema))).fetchone()
            if row is None:raise RuntimeError('missing inventory result')
            connections[index].execute('COMMIT')
            record({'request_id':str(index),'kind':'completed','mono_ns':time.monotonic_ns(),'stock':row[0]})
        except BaseException as exc:
            record({'request_id':str(index),'kind':'failed','mono_ns':time.monotonic_ns(),'error':type(exc).__name__})
            try:connections[index].execute('ROLLBACK')
            except Exception:pass
    try:
        total=INITIAL_CLIENTS+len(ARRIVAL_OFFSETS)
        for i in range(total):
            c=psycopg.connect(dsn,autocommit=True,application_name='gaps_wait_'+str(i),connect_timeout=5)
            for setting in ('statement_timeout','lock_timeout','idle_in_transaction_session_timeout'):
                c.execute('SET '+setting+"='0'")
                assert c.execute('SHOW '+setting).fetchone()[0]=='0'
            connections.append(c);start_events.append(threading.Event())
        for i in range(INITIAL_CLIENTS):
            t=threading.Thread(target=query,args=(i,),daemon=True);threads.append(t);t.start()
        assert all(start_events[i].wait(5) for i in range(INITIAL_CLIENTS))
        pipe.send({'ok':True,'initial_pids':[connections[i].info.backend_pid for i in range(INITIAL_CLIENTS)],'client_pid':os.getpid()})
        command=pipe.recv();barrier=command['barrier_ns'];end=barrier+round(WINDOW_SECONDS*1e9)
        for j,offset in enumerate(ARRIVAL_OFFSETS,INITIAL_CLIENTS):
            t=threading.Thread(target=query,args=(j,barrier+round(offset*1e9)),daemon=True);threads.append(t);t.start()
        remaining=(end-time.monotonic_ns())/1e9
        if remaining>0:time.sleep(remaining)
        # Close the window BEFORE cancellation. Read the finished journal after
        # cleanup so an event flushed late but timestamped before t1 is retained.
        observation_closed=time.monotonic_ns();closed_window.set()
        for c in connections:
            try:c.cancel()
            except Exception:pass
        for t in threads:t.join(5)
        if any(t.is_alive() for t in threads):raise RuntimeError('client thread not reaped')
        with lock:observed=[json.loads(line) for line in log.read_text().splitlines()]
        metric=measure(observed,barrier,end,round(SLO_SECONDS*1e9))
        pipe.send({'ok':True,'metric':metric,'events':observed,'observation_closed_ns':observation_closed,
                   'cleanup_started_ns':observation_closed,'client_pid':os.getpid()})
    except BaseException:
        try:pipe.send({'ok':False,'error':traceback.format_exc()})
        except (EOFError,BrokenPipeError):pass
        raise
    finally:
        for c in connections:
            try:c.cancel()
            except Exception:pass
        for t in threads:t.join(5)
        for c in connections:c.close()
        pipe.close()
        if any(t.is_alive() for t in threads):raise RuntimeError('client thread not reaped')


class ClientGroup:
    def __init__(self,dsn,binding,folder):
        folder=Path(folder);folder.mkdir(parents=True,exist_ok=False);self.folder=folder
        ctx=mp.get_context('spawn');self.pipe,child=ctx.Pipe()
        self.process=ctx.Process(target=worker,args=(child,dsn,binding['schema'],str(folder/'CLIENT_EVENTS.jsonl')))
        self.process.start();child.close();self.closed=False
        if not self.pipe.poll(15):self.close();raise TimeoutError('client startup timeout')
        value=self.pipe.recv()
        if not value['ok']:self.close();raise RuntimeError(value['error'])
        self.ready=value
        assert value['client_pid']!=os.getpid() and value['client_pid']!=binding['owner_pid']
        import psycopg
        # Ensure the initial requests really wait on the fixture DDL before t0.
        until=time.monotonic()+5
        with psycopg.connect(dsn,autocommit=True) as c:
            while True:
                found=[c.execute('SELECT pg_blocking_pids(%s)',(pid,)).fetchone()[0] for pid in value['initial_pids']]
                if all(binding['ddl_pid'] in pids for pids in found):break
                if time.monotonic()>=until:self.close();raise RuntimeError('initial external clients did not block')
                time.sleep(.01)
    def begin(self):
        self.barrier=time.monotonic_ns();self.pipe.send({'barrier_ns':self.barrier})
        return self.barrier
    def finish(self):
        if not self.pipe.poll(WINDOW_SECONDS+15):raise TimeoutError('client observation timeout')
        value=self.pipe.recv()
        if not value['ok']:raise RuntimeError(value['error'])
        assert value['metric']['barrier_ns']==self.barrier
        from protocol import save
        save(self.folder/'CLIENT_RECEIPT.json',value)
        self.close();return value
    def close(self):
        if self.closed:return
        self.closed=True
        self.pipe.close();self.process.join(8)
        if self.process.is_alive():self.process.terminate();self.process.join(5)
        if self.process.is_alive() or self.process.exitcode:raise RuntimeError('client process not cleanly reaped')
