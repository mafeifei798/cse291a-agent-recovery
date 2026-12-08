"""Allow only local Unix IPC; reject Python HTTP sockets and API-key lookup."""
import os,socket

def install():
    if not getattr(socket.socket,'gaps_local_only',False):
        original=socket.socket
        class UnixSocket(original):
            gaps_local_only=True
            def __init__(self,family=socket.AF_INET,*args,**kw):
                if family!=socket.AF_UNIX:raise RuntimeError('GAPS_INTERNET_DISABLED')
                super().__init__(family,*args,**kw)
        socket.socket=UnixSocket
    if not getattr(os.environ.get,'gaps_no_key',False):
        get=os.environ.get
        def no_key(name,*args):
            if name in ('OPENAI_API_KEY','TRITONAI_API_KEY'):raise RuntimeError('GAPS_KEY_LOOKUP_FORBIDDEN')
            return get(name,*args)
        no_key.gaps_no_key=True;os.environ.get=no_key
