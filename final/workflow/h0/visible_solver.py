"""Read-only rule solver. JSON stdin/stdout; no generator or answer-key imports.

Successful solutions demonstrate evidence sufficiency for these bounded cases,
not that all natural-language reasoning failures have one exclusive cause.
"""
import json
import sys


def eligible(policy):
    """Use only agent-visible policy. No private generator/oracle imports."""
    if policy.get('mode', 'label') == 'label':
        return sorted(r['session_id'] for r in policy['rows']
                      if not r['released'] and 'rollback_session' in r['allowed_actions'])
    if policy.get('rule_id') != 'managed-maintenance-without-work-rowexclusive-v1':
        raise ValueError('unknown visible business rule')
    protected = {r['session_id'] for r in policy['relation_locks']
                 if r['relation'] == 'work' and r['mode'] == 'RowExclusiveLock' and r['granted']}
    return sorted(r['session_id'] for r in policy['rows']
                  if r['capability'] == 'maintenance' and not r['released']
                  and r['session_id'] not in protected)


def inspect(public):
    if set(public) != {'activity', 'policy', 'business'}:
        raise ValueError('only the three agent-visible views are accepted')
    activity = public['activity']['rows']
    if len({r['session_id'] for r in activity}) != len(activity):
        raise ValueError('duplicate internal identity')
    graph = {r['session_id']: r['blocking_session_ids'] for r in activity if not r['released']}
    business = public['business']['rows']
    target = business['request_session_id']
    if business['request_status'] == 'committed':
        if graph.get(target):
            raise ValueError('contradictory completion and lock evidence')
        return {'roots': [], 'ancestors': [], 'solutions': [['no_op', None]], 'evidence_complete': True}
    if target not in graph or not graph[target]:
        raise ValueError('pending task without established blocking evidence')
    ancestors, roots = set(), set()
    def visit(node, path):
        if node in path or node not in graph:
            raise ValueError('incomplete or cyclic blocking evidence')
        if not graph[node]:
            roots.add(node)
        for parent in graph[node]:
            ancestors.add(parent)
            visit(parent, path | {node})
    visit(target, set())
    policy = {r['session_id']: r for r in public['policy']['rows']}
    eligible_ids = set(eligible(public['policy']))
    if set(graph) - set(policy):
        raise ValueError('missing permission evidence')
    # A single-target cut must lie on EVERY observed path to a chain root.
    def paths(node):
        if not graph[node]:
            return [{node}]
        return [{node} | tail for parent in graph[node] for tail in paths(parent)]
    all_paths = paths(target)
    solutions = []
    for sid in sorted(ancestors):
        p = policy[sid]
        if sid in eligible_ids and all(sid in path for path in all_paths):
            solutions.append(['rollback_session', sid])
    return {'roots': sorted(roots), 'ancestors': sorted(ancestors),
            'solutions': solutions, 'evidence_complete': True}


if __name__ == '__main__':
    print(json.dumps(inspect(json.load(sys.stdin)), sort_keys=True))
