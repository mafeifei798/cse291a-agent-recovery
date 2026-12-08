"""One-shot local RPC. No retries, credentials, or model API."""
import json
import socket

def rpc(root, method, **args):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as s:
        s.settimeout(15)
        s.connect(str(root/'env.sock'))
        s.sendall(json.dumps({'method':method,'args':args}).encode()+b'\n')
        stream=s.makefile('rb'); raw=stream.readline(65537)
    if not raw: raise ConnectionError('environment reply missing; query operation status, do not resend')
    r=json.loads(raw)
    if not r['ok']: raise RuntimeError(r['error'])
    return r['result']


def observe_window(root):
    """Wait locally for the fixed horizon; no long blocking socket or retry."""
    import time
    value=rpc(root,'observe',wait=False)
    end=value['window']['start']+value['window']['seconds']
    time.sleep(max(0,end-time.monotonic()))
    return rpc(root,'observe',wait=False)
