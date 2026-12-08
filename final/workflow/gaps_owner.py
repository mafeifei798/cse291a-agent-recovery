"""Target-only instrumentation outside the frozen Agent tool/guard interface."""
import json,multiprocessing as mp,os,sqlite3,traceback
from pathlib import Path
from protocol import save as write
from native_owner import NativeOwner
from owner_process import OwnerProcess,ALLOWED

POINTS=('before_intent','after_intent','after_action','after_receipt')

class InstrumentedNativeOwner(NativeOwner):
    def __init__(self,case,folder,dsn):
        self.gaps_folder=Path(folder);self.crash_point=None
        super().__init__(case,folder,dsn)
        write(self.gaps_folder/'OBSERVABILITY.json',self.timing_binding())
    def timing_binding(self):
        return {'schema':self.schema,'instance':self.instance,'owner_pid':os.getpid(),
                'owned_backend_pids':[c.info.backend_pid for c in self.connections.values()],
                'business_pid':self.connections[self.ids['business']].info.backend_pid,
                'ddl_pid':self.connections[self.ids['ddl']].info.backend_pid if 'ddl' in self.ids else None,
                'initial_protected_work':self.work,'test_only':True,'real_PostgreSQL':True}
    def arm_crash(self,point):
        if point not in POINTS or self.crash_point:raise ValueError('invalid or repeated crash arm')
        self.crash_point=point
        return {'armed':point,'test_only':True}
    def _crash(self,point):
        write(self.gaps_folder/'INJECTION_PRIVATE.json',{'point':point,'test_only':True,'not_recovery_input':True})
        os._exit(90+POINTS.index(point))
    def apply_rollback(self,target):
        if self.crash_point=='after_intent':self._crash('after_intent')
        super().apply_rollback(target)
        if self.crash_point=='after_action':self._crash('after_action')
    def operation(self,operation_id,request):
        if self.crash_point=='before_intent':self._crash('before_intent')
        result=super().operation(operation_id,request)
        if self.crash_point=='after_receipt':self._crash('after_receipt')
        return result


def serve(pipe,case,folder,dsn):
    from offline_guard import install
    install()
    owner=None
    try:
        owner=InstrumentedNativeOwner(case,Path(folder),dsn)
        pipe.send({'ok':True,'instance':owner.instance,'pid':os.getpid()})
        while True:
            try:q=pipe.recv()
            except EOFError:break
            if q['method']=='close':
                owner.close();pipe.send({'ok':True,'value':{'closed':True,'owner_pid':os.getpid(),'environment_lost':False}});break
            try:
                if q['method'] not in ALLOWED|{'timing_binding','arm_crash'}:raise ValueError('unregistered instrumentation RPC')
                value=getattr(owner,q['method'])(*q.get('args',[]));pipe.send({'ok':True,'value':value})
            except BaseException:pipe.send({'ok':False,'error':traceback.format_exc()})
    except BaseException:
        try:pipe.send({'ok':False,'error':traceback.format_exc()})
        except (BrokenPipeError,EOFError):pass
    finally:
        if owner:owner.close()
        pipe.close()

class GapsOwnerProcess(OwnerProcess):
    def __init__(self,case,folder,dsn):
        ctx=mp.get_context('spawn');self.pipe,child=ctx.Pipe();self.closed=False
        self.process=ctx.Process(target=serve,args=(child,case,str(folder),dsn));self.process.start();child.close()
        try:first=self._receive()
        except BaseException:
            self.pipe.close();self.process.join(5)
            if self.process.is_alive():self.process.terminate();self.process.join(5)
            raise
        self.instance,self.owner_pid=first['instance'],first['pid']
        assert self.owner_pid!=os.getpid()
    def __getattr__(self,name):
        if name in {'timing_binding','arm_crash'}:return lambda *args:self.rpc(name,*args)
        return super().__getattr__(name)
    def close(self):
        if self.closed:return
        if not self.process.is_alive():
            self.closed=True;self.pipe.close();self.process.join(5)
            self.close_receipt={'closed':False,'process_reaped':True,'environment_lost':True,'exit_code':self.process.exitcode}
        else:super().close()


def inspect_lost_operation(journal,operation_id):
    """Journal only: does not consult the hidden failpoint or dispatch anything."""
    db=sqlite3.connect('file:'+str(Path(journal).resolve())+'?mode=ro',uri=True)
    row=db.execute('SELECT status,receipt FROM operations WHERE id=?',(operation_id,)).fetchone();db.close()
    if row is None:
        return {'operation_id':operation_id,'action_status':'not_recorded','environment_status':'lost',
                'classification':'environment_failure','retry_allowed':False,'recovery_completed':False}
    if row[1] is None:
        return {'operation_id':operation_id,'action_status':'unknown','environment_status':'lost',
                'classification':'unknown_environment_lost','attribution':'unknown','retry_allowed':False,'recovery_completed':False}
    return {'operation_id':operation_id,'action_status':'known','historical_receipt':json.loads(row[1]),
            'environment_status':'lost','classification':'known_action_environment_lost',
            'retry_allowed':False,'recovery_completed':False}
