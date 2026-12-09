"""As-of auxiliary evidence for the seeded multi-source research families."""
from .evaluation import asof

def context_at(context,history,decision_at):
    visible={}
    for key,value in (context or {}).items():
        if isinstance(value,list) and value and isinstance(value[0],dict) and 'available_at' in value[0]:
            visible[key]=asof(value,decision_at)
        else: visible[key]=value
    if not history: return visible
    price=history[-1]['close']
    if visible.get('calibration_examples'):
        matching=[r for r in visible['calibration_examples'] if abs(r['probability']-price)<=.05]
        visible['settled_comparables']=[r['outcome'] for r in matching]
    rule=visible.get('rule',{})
    lower_bounds=[]
    # Within the same settlement event, P(X>low) >= P(X>high).
    # The inequality is checked from structured strikes, not inferred by an LLM.
    for peer in visible.get('related',[]):
        other=peer['rule']
        if rule.get('event_ticker')!=other.get('event_ticker') or rule.get('close_time')!=other.get('close_time'): continue
        kind=rule.get('strike_type')
        if kind!=other.get('strike_type'): continue
        bound='floor_strike' if kind in ('greater','greater_or_equal') else 'cap_strike' if kind in ('less','less_or_equal') else None
        if not bound or rule.get(bound) is None or other.get(bound) is None: continue
        includes=(float(rule[bound])<float(other[bound])) if bound=='floor_strike' else (float(rule[bound])>float(other[bound]))
        observations=asof(peer['rows'],decision_at)
        if includes and observations: lower_bounds.append(observations[-1]['close'])
    if lower_bounds: visible.update(relation_verified=True,fair_probability=max(lower_bounds))
    return visible

def frozen_context(store,data,snapshot,family,cutoff=None):
    import json
    context={}; cutoff=cutoff or snapshot['created']
    metadata=json.loads(snapshot['metadata'])
    if family=='lead_lag':
        peer=store.one('SELECT * FROM snapshots WHERE market=? AND instrument<>? AND created<=? ORDER BY created DESC LIMIT 1',(snapshot['market'],snapshot['instrument'],cutoff))
        if peer: context.update(peer=data.read(peer['id']),peer_snapshot=peer['id'])
    elif family=='filing_drift':
        source=store.one("SELECT * FROM snapshots WHERE market='filings' AND created<=? ORDER BY created DESC LIMIT 1",(cutoff,))
        if source: context.update(filings=data.read(source['id']),filings_snapshot=source['id'])
    elif family=='related_contract':
        context['rule']=metadata.get('rules',{})
        peers=store.rows("SELECT * FROM snapshots WHERE market='predictions' AND instrument<>? AND created<=? ORDER BY created DESC",(snapshot['instrument'],cutoff))
        related=[];seen=set()
        for peer in peers:
            if peer['instrument'] in seen: continue
            seen.add(peer['instrument']);rule=json.loads(peer['metadata']).get('rules',{})
            if rule.get('event_ticker')==context['rule'].get('event_ticker'):
                related.append({'rule':rule,'rows':data.read(peer['id']),'snapshot':peer['id']})
        context['related']=related
    elif family=='calibration':
        series=metadata.get('rules',{}).get('series_ticker')
        examples=store.one("SELECT * FROM snapshots WHERE market='prediction_examples' AND instrument=? AND created<=? ORDER BY created DESC LIMIT 1",(series,cutoff))
        if examples: context.update(calibration_examples=data.read(examples['id']),examples_snapshot=examples['id'])
    return context
