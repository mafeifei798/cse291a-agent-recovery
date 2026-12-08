"""Independently compare an approved checkpoint with the owner's durable intent."""
import json
import sqlite3
from pathlib import Path
from seal import load


def audit(checkpoint, journal, operation_id, owner_instance):
    state=load(checkpoint)
    if state['instance'] != owner_instance:
        raise ValueError('owner differs from sealed approval')
    review,plan=state['latest_review'],state['current_plan']
    if review['payload']['decision']!='approve' or review['payload']['plan_id']!=plan['id']:
        raise ValueError('missing plan-specific approval')
    packets=state['approval']
    views={p['view']:p['value'] for p in packets}
    if len(packets)!=3 or set(views)!={'activity','policy','business'}:
        raise ValueError('missing evidence')
    target=plan['payload']['target_session_id']
    identity=None
    if target:
        row,=[r for r in views['activity']['rows'] if r['session_id']==target]
        identity=dict(session=target,instance=owner_instance,pid=row['pid'],
                      epoch=row['epoch'],xact_start=row['xact_start'])
    conn=sqlite3.connect(Path(journal).resolve().as_uri()+'?mode=ro',uri=True)
    try:
        record=conn.execute('SELECT request,status FROM operations WHERE id=?',(operation_id,)).fetchone()
    finally:
        conn.close()
    if record is None:
        raise ValueError('missing operation')
    request=json.loads(record[0])
    return {'identity_matches':request['identity']==identity,'read_set_matches':request['read_set']==packets,
            'action_matches':(request['action'],request['target'])==(plan['payload']['action'],target),
            'status':record[1]}
