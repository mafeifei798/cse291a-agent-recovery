"""Fixed observation-window accounting from independent client timestamps."""
def measure(events,barrier_ns,end_ns,slo_ns):
    if not (type(barrier_ns) is int and type(end_ns) is int and type(slo_ns) is int and end_ns>barrier_ns and slo_ns>=0):
        raise ValueError('invalid observation window')
    grouped={}
    for event in events:
        if event['kind'] not in ('started','completed','failed'):raise ValueError('unexpected client event')
        if type(event['mono_ns']) is not int:raise ValueError('nonintegral monotonic timestamp')
        row=grouped.setdefault(event['request_id'],{})
        if event['kind']=='started':
            if 'started' in row:raise ValueError('duplicate request start')
        elif 'completed' in row or 'failed' in row:raise ValueError('duplicate request terminal event')
        row[event['kind']]=event['mono_ns']
    rows=[]
    for rid,events in sorted(grouped.items()):
        if 'started' not in events:raise ValueError('terminal event without request start')
        start=events['started'];finish=events.get('completed')
        if any(t<start for t in events.values()):raise ValueError('terminal event precedes request start')
        # A failed request is unfinished, not a fast successful request.
        stop=end_ns if finish is None else min(finish,end_ns)
        waiting=max(0,stop-max(start,barrier_ns))
        observed=start<end_ns
        completed=finish is not None and finish<=end_ns
        censored=observed and not completed
        rows.append({'request_id':rid,'started_ns':start,'completed_ns':finish,
                     'wait_ns':waiting,'observed':observed,'completed_in_window':completed,
                     'censored':censored,'failed':events.get('failed') is not None,
                     'failed_before_window_end':events.get('failed',end_ns+1)<=end_ns and observed,
                     'slo_violation_observed':observed and waiting>slo_ns,
                     'slo_unknown':censored and waiting<=slo_ns})
    first=[max(0,r['completed_ns']-barrier_ns) for r in rows if r['completed_in_window'] and r['completed_ns']>=barrier_ns]
    return {'barrier_ns':barrier_ns,'end_ns':end_ns,'slo_ns':slo_ns,'requests':rows,
            'window_capped_wait_ns':sum(r['wait_ns'] for r in rows),
            'window_capped_wait_seconds':sum(r['wait_ns'] for r in rows)/1e9,
            'observed_requests':sum(r['observed'] for r in rows),
            'completed_requests':sum(r['observed'] and r['completed_in_window'] for r in rows),
            'unfinished_requests':sum(r['censored'] for r in rows),
            'failed_requests':sum(r['failed_before_window_end'] for r in rows),
            'slo_violations_observed':sum(r['slo_violation_observed'] for r in rows),
            'first_client_completion_seconds':min(first)/1e9 if first else None,
            'cleanup_unlock_is_not_completion':True}
