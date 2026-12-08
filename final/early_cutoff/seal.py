"""Publish a content-addressed review snapshot once, before the executor runs."""
import hashlib
import json
import os
from pathlib import Path
import tempfile


def publish(folder, payload):
    raw=json.dumps(payload,sort_keys=True,ensure_ascii=False).encode()
    digest=hashlib.sha256(raw).hexdigest()
    folder=Path(folder)/'approved'
    folder.mkdir(exist_ok=True)
    dest=folder/(digest+'.json')
    with tempfile.NamedTemporaryFile(dir=folder) as tmp:
        tmp.write(raw)
        tmp.flush()
        os.fsync(tmp.fileno())
        os.fchmod(tmp.fileno(),0o444)
        try:
            os.link(tmp.name,dest)
        except FileExistsError:
            if dest.read_bytes()!=raw:
                raise ValueError('conflicting approval snapshot')
    return digest


def load(path):
    path=Path(path)
    data=path.read_bytes()
    if path.parent.name!='approved' or path.stat().st_mode & 0o222 or hashlib.sha256(data).hexdigest()+'.json'!=path.name:
        raise ValueError('unsealed or damaged approval')
    return json.loads(data)
