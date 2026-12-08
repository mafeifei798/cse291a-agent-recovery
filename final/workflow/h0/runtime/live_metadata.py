"""Explicit metadata schema, no credentials or provider administration fields."""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING, localcontext
from accounting import Stop
MODEL='api-glm-5.3-flash'

def fetch_and_record(transport,kind,deadline,path):
    """Persist a safe metadata receipt before schema/amount validation."""
    from dbagentlab.core import save
    body=sanitize(kind,transport.metadata(kind,deadline))
    save(path,body)
    return body

def nano(v):
    if isinstance(v,bool) or v is None:raise Stop('METADATA_AMOUNT')
    try:d=Decimal(str(v))*1000000000
    except (InvalidOperation, ValueError):raise Stop('METADATA_AMOUNT') from None
    if not d.is_finite() or d<0 or d!=d.to_integral_value():raise Stop('METADATA_AMOUNT')
    return int(d)

def sanitize(kind,body):
    if kind=='models':return {'data':[{'id':r.get('id')} for r in body.get('data',[])]}
    if kind=='prices':
        keys=('input_cost_per_token','output_cost_per_token','cache_read_input_token_cost','max_input_tokens','max_output_tokens')
        return {'data':[{'model_name':r.get('model_name'),'model_info':{k:r.get('model_info',{}).get(k) for k in keys}} for r in body.get('data',[])]}
    if kind=='balance':return {'info':{k:body.get('info',{}).get(k) for k in ('spend','max_budget')}}
    raise Stop('METADATA_KIND')

def spend_nano(body,permit):
    """Enclose aggregate spend; do not round token prices or forgive discrepancies."""
    value=body.get('info',{}).get('spend')
    if isinstance(value,bool) or value is None or len(str(value))>64:raise Stop('METADATA_AMOUNT')
    try:
        with localcontext() as context:
            context.prec=100
            amount=Decimal(str(value))
            if not amount.is_finite() or not 0<=amount<=Decimal('1000000000000'):raise Stop('METADATA_AMOUNT')
            d=amount*1000000000
            return {'lo_nano':int(d.to_integral_value(rounding=ROUND_FLOOR)),
                'hi_nano':int(d.to_integral_value(rounding=ROUND_CEILING)),
                'raw_decimal':str(value),'policy':'enclosing_integer_nano_interval'}
    except (InvalidOperation, ValueError):raise Stop('METADATA_AMOUNT') from None

def validate_preflight(models,prices,balance,config,permit):
    if MODEL not in {r['id'] for r in models['data']}:raise Stop('MODEL_NOT_PERMITTED')
    selected=[r['model_info'] for r in prices['data'] if r['model_name']==MODEL]
    if not selected:raise Stop('PRICE_METADATA_SCHEMA')
    def binding(p):
        return (nano(p['input_cost_per_token']),nano(p['output_cost_per_token']),
            nano(p['cache_read_input_token_cost']) if p.get('cache_read_input_token_cost') is not None else nano(p['input_cost_per_token']),
            p.get('max_input_tokens'),p.get('max_output_tokens'))
    signatures=[binding(p) for p in selected]
    if any(v!=signatures[0] for v in signatures[1:]):raise Stop('CONFLICTING_PRICE_ROUTES')
    p=selected[0]
    if nano(p['input_cost_per_token'])!=config['input_nano'] or nano(p['output_cost_per_token'])!=config['output_nano']:raise Stop('PRICE_CHANGED')
    # A missing cache price is conservatively billed at the full input price.
    cache=p.get('cache_read_input_token_cost')
    expected_cache=nano(cache) if cache is not None else config['input_nano']
    if config['cached_input_nano']!=expected_cache:raise Stop('CACHE_PRICE_CHANGED')
    spend=spend_nano(balance,permit);limit=nano(balance['info']['max_budget'])
    if limit-spend['hi_nano']<config['batch_cap_nano']:raise Stop('PROVIDER_BALANCE_LOW')
    if not isinstance(p.get('max_output_tokens'),int) or p['max_output_tokens']<config['max_output_tokens']:raise Stop('OUTPUT_LIMIT_UNVERIFIED')
    return spend
