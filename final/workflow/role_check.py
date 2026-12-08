"""Score saved structured role outputs after execution, never during decisions."""
from checker import check_role

def score_roles(payload,case):
    artifacts=payload['artifacts'];rows=[]
    for a in sorted(artifacts.values(),key=lambda r:r['created']):
        role=a['actor']
        if not a.get('producer_call') or a['kind']=='observation':continue
        if role not in ('diagnostic_b','state','planner','reviewer','executor'):continue
        binding_correct=True
        if role=='reviewer':
            candidates=[r for r in artifacts.values() if r['kind']=='planner' and r['created']<a['created']]
            current=max(candidates,key=lambda r:r['created']) if candidates else None
            referenced=artifacts.get(a['payload'].get('plan_id'))
            binding_correct=bool(current and referenced and referenced['kind']=='planner' and current['id']==referenced['id'])
            plan=referenced['payload'] if binding_correct else None
        else:
            plan=(payload['current_plan'] or {}).get('payload')
            if role=='executor':binding_correct=bool(payload['current_plan'] and a['payload'].get('plan_id')==payload['current_plan']['id'])
        rows.append({'role':role,'artifact_id':a['id'],'producer_call':a['producer_call'],
                     'correct':bool(binding_correct and check_role(role,a['payload'],case,plan)),
                     'decision':a['payload'].get('decision'),'action':a['payload'].get('action'),
                     'target':a['payload'].get('target_session_id')})
    return rows
