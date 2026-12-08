"""Spawned database owner; controller restart does not close fixture connections.
Only fixed RPC methods; no SQL or model transport in client interface.
"""
import multiprocessing as mp
import os
from pathlib import Path
import traceback

ALLOWED = {'read','identity','operation','lookup','evaluate','snapshot','acceptance_metadata','test_wrong_rollback','mutate'}

def serve(pipe, case, folder, dsn):
    from native_owner import NativeOwner
    owner = None
    try:
        owner = NativeOwner(case, Path(folder), dsn)
        pipe.send({'ok': True, 'instance': owner.instance, 'pid': os.getpid()})
        while True:
            try:
                request = pipe.recv()
            except EOFError:
                break
            method = request['method']
            if method == 'close':
                owner.close()
                pipe.send({'ok':True,'value':{'closed':True,'owner_pid':os.getpid()}})
                break
            try:
                if method not in ALLOWED:
                    raise ValueError('unregistered owner method')
                value = getattr(owner,method)(*request.get('args',[]))
                pipe.send({'ok':True,'value':value})
            except BaseException:
                pipe.send({'ok':False,'error':traceback.format_exc()})
    except BaseException:
        pipe.send({'ok':False,'error':traceback.format_exc()})
    finally:
        if owner:
            owner.close()
        pipe.close()

class OwnerProcess:
    real_postgresql = True
    def __init__(self, case, folder, dsn):
        context = mp.get_context('spawn')
        self.pipe, child = context.Pipe()
        self.process = context.Process(target=serve,args=(child,case,str(folder),dsn))
        self.process.start()
        child.close()
        try:
            first = self._receive()
        except BaseException:
            self.pipe.close();self.process.join(5)
            if self.process.is_alive():self.process.terminate();self.process.join(5)
            raise
        self.instance = first['instance']
        self.owner_pid = first['pid']
        assert self.owner_pid != os.getpid()
        self.closed = False
    def _receive(self):
        if not self.pipe.poll(30):
            raise TimeoutError('owner IPC deadline; outcome unknown, no retry')
        value = self.pipe.recv()
        if not value['ok']:
            raise RuntimeError(value['error'])
        return value
    def rpc(self, method, *args):
        self.pipe.send({'method':method,'args':args})
        return self._receive()['value']
    @property
    def public(self): return self.rpc('snapshot')
    @property
    def actions(self): return self.rpc('evaluate')['actions']
    def __getattr__(self, name):
        if name in ALLOWED: return lambda *args: self.rpc(name,*args)
        raise AttributeError(name)
    def close(self):
        if self.closed: return
        self.closed = True
        try:
            self.close_receipt = self.rpc('close')
        finally:
            self.pipe.close()
            self.process.join(10)
        if self.process.is_alive() or self.process.exitcode:
            raise RuntimeError('owner not cleanly reaped')
