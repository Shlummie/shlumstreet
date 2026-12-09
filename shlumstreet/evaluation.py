"""Trusted accounting and as-of evaluation. Strategies emit signals, never P&L."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import asyncio
import math
import statistics
from .data import epoch, timestamp
from .store import digest

VERSION="evaluator-1.0"

def fee(market, price, quantity, rate):
    p,q,r=map(lambda x:Decimal(str(x)),(price,quantity,rate))
    value=r*q*p*(1-p) if market=="predictions" else r*q*p
    return float(value.quantize(Decimal("0.01"),rounding=ROUND_CEILING))

def fill(market, side, desired, price, available, cash, metadata, cost_multiplier=1):
    if not all(math.isfinite(float(x)) for x in (desired,price,available,cash)) or price<=0 or desired<=0: return None
    if market=="predictions" and price>=1: return None
    identity=metadata.get("identity",{})
    lot=1.0 if market in ("equities","predictions") else 10**(-int(identity.get("lot_decimals",8)))
    minimum=float(identity.get("ordermin",lot))
    minimum_cost=float(identity.get("costmin",0))
    rate=float(metadata.get("fee_rate",0.008))*cost_multiplier
    quantity=min(desired,max(0,available))
    if side=="buy": quantity=min(quantity,cash/(price*(1+rate)+0.01))
    quantity=float((Decimal(str(quantity))/Decimal(str(lot))).to_integral_value(rounding=ROUND_FLOOR)*Decimal(str(lot)))
    if quantity<minimum or quantity*price<minimum_cost: return None
    commission=fee(market,price,quantity,rate)
    if side=="buy" and quantity*price+commission>cash+1e-8: return None
    return {"quantity":quantity,"price":price,"fee":commission,"notional":quantity*price}

def asof(rows, decision_at):
    decision=epoch(decision_at)
    visible=[row for row in rows if epoch(row["available_at"])<=decision]
    if any(epoch(r["source_at"])>decision for r in visible): raise ValueError("Look-ahead: source time exceeds decision time")
    return visible

def assert_observations(rows, decision_at):
    if any(epoch(r["available_at"])>epoch(decision_at) for r in rows):
        raise ValueError("Look-ahead: observation was unavailable at decision time")

def signal(strategy, history, context=None):
    context=context or {}
    params=strategy.get("parameters",{})
    window=max(2,min(120,int(params.get("lookback",6))))
    threshold=max(0.0001,min(.5,float(params.get("threshold",.01))))
    if len(history)<window+1: return 0.0
    prices=[float(r["close"]) for r in history[-window-1:]]
    if min(prices)<=0: return 0.0
    change=prices[-1]/prices[0]-1
    family=strategy.get("kind")
    if family=="momentum": return float(change>threshold)
    if family=="reversal": return float(change < -threshold)
    if family=="filing_drift":
        filings=context.get("filings",[])
        recent=[f for f in filings if f["instrument"]==history[-1]["instrument"] and 0<=epoch(history[-1]["available_at"])-epoch(f["available_at"])<=86400]
        return float(bool(recent) and change>threshold)
    if family=="lead_lag":
        peer=context.get("peer",[])
        if len(peer)<window+1: return 0.0
        peer_change=peer[-1]["close"]/peer[-window-1]["close"]-1
        return float(peer_change>threshold and change<peer_change/2)
    if family=="related_contract":
        # Rules, exclusivity and identical settlement time must be independently verified.
        if not context.get("relation_verified"): return 0.0
        return float(context.get("fair_probability",0)-prices[-1]>threshold)
    if family=="calibration":
        settled=context.get("settled_comparables",[])
        if len(settled)<100: return 0.0
        return float(sum(settled)/len(settled)-prices[-1]>threshold)
    return 0.0

def settlement_release(at):
    # Settlement uses next US banking day, including observed federal holidays.
    from .holidays import next_settlement_day
    return next_settlement_day(datetime.fromisoformat(at)).isoformat()

def metrics(trades, capital, curve, warnings=None):
    net=sum(t["net"] for t in trades)
    doubled=sum(t["gross"]-2*t["costs"] for t in trades)
    groups=defaultdict(float)
    for t in trades: groups[t.get("event_id") or t["closed"][:10]]+=t["net"]
    values=list(groups.values())
    sd=statistics.stdev(values) if len(values)>1 else 0
    peak=capital; drawdown=0
    for value in curve:
        peak=max(peak,value); drawdown=max(drawdown,peak-value)
    return {"net_usd":round(net,6),"doubled_cost_net_usd":round(doubled,6),"trades":len(trades),"groups":len(groups),
        "return_fraction":net/capital,"max_drawdown_usd":drawdown,"group_sharpe":statistics.mean(values)/sd if sd else 0,
        "mean_net_trade":net/len(trades) if trades else 0,"win_rate":sum(t["net"]>0 for t in trades)/len(trades) if trades else 0,
        "warnings":warnings or [],"version":VERSION,"trade_hash":digest(trades)}

async def evaluate(strategy, rows, metadata, settings, worker=None, stress=1.0, context=None):
    if len(rows)<40: raise ValueError("At least 40 closed bars are required for evaluation")
    market=strategy["market"]
    capital=float(settings["capital"])/3
    position_cap=float(settings["capital"])*settings["max_position_fraction"]
    cash=capital; quantity=0.; entry=0.; entry_fee=0.; opened=None; entry_mid=0.; trades=[]; curve=[]; pending=[]
    max_hold=max(1,min(120,int(strategy.get("parameters",{}).get("hold_bars",6))))
    held=0; last_source=None
    spread_bps=(settings["stock_spread_bps"] if market=="equities" else settings["crypto_slippage_bps"] if market=="crypto" else 100)*stress
    warnings=[]
    if market=="equities" and metadata.get("corporate_actions",{}).get("status")=="unverified": warnings.append("Corporate actions unavailable; no advancement")
    if market=='equities':
        actions=metadata.get('corporate_actions',{})
        collections=actions.get('corporate_actions',actions)
        if any(isinstance(v,list) and v for v in collections.values()): warnings.append('Raw-price window contains corporate actions requiring reconciliation; no advancement')
    if market=="predictions": warnings.append("Historical candle fills are indicative; recorded books and verified fees required forward")
    gap_limit=metadata.get("interval_seconds",3600)*2
    for index,row in enumerate(rows):
        if index%32==0: await asyncio.sleep(0)
        decision=row["source_at"]
        for release,amount in list(pending):
            if release<=decision: cash+=amount; pending.remove((release,amount))
        visible=asof(rows[:index],decision)
        assert_observations(visible,decision)
        if not visible: continue
        from .features import context_at
        local=context_at(context,visible,decision)
        # Generated code only sees this prefix via stdin; full data is never mounted.
        if worker:
            target=await worker.observe(visible, strategy.get("parameters",{}), decision)
        else: target=signal(strategy,visible,local)
        if not isinstance(target,(int,float)) or not math.isfinite(target) or not 0<=target<=1: raise ValueError("Strategy target must be a finite long-only fraction in [0,1]")
        gap=last_source is not None and epoch(row["source_at"])-epoch(last_source)>gap_limit
        last_source=row["source_at"]
        price=float(row["open"])
        if price<=0: continue
        # Participation limit is based only on the preceding completed bar.
        liquidity=max(0,float(visible[-1]["volume"])*.01/stress)
        half=spread_bps/20000
        if quantity and (target==0 or held>=max_hold or index==len(rows)-1 or gap):
            execution=fill(market,"sell",quantity,max(.0001,price*(1-half)),liquidity,cash,metadata,stress)
            if execution:
                sold=execution["quantity"]; proportion=sold/quantity
                costs=entry_fee*proportion+execution["fee"] + sold*((entry-entry_mid)+(price-execution["price"]))
                gross=(price-entry_mid)*sold
                value=execution["notional"]-execution["fee"]
                if market=="equities": pending.append((settlement_release(decision),value))
                else: cash+=value
                trades.append({"opened":opened,"closed":decision,"quantity":sold,"entry":entry,"exit":execution["price"],"gross":gross,"costs":costs,"net":gross-costs,"event_id":metadata.get("event_id")})
                entry_fee*=1-proportion; quantity-=sold
        if not quantity and target>0 and not gap and index<len(rows)-max_hold-1:
            execution=fill(market,"buy",min(position_cap*target,cash)/(price*(1+half)),price*(1+half),liquidity,cash,metadata,stress)
            if execution:
                quantity=execution["quantity"]; entry=execution["price"]; entry_mid=price; entry_fee=execution["fee"]
                cash-=execution["notional"]+entry_fee; held=0; opened=decision
        held+=1
        curve.append(cash+sum(p[1] for p in pending)+quantity*price)
    if quantity: warnings.append("Unclosed position at sample end; no advancement")
    result=metrics(trades,capital,curve,warnings)
    result.update({"stress":stress,"start":rows[0]["source_at"],"end":rows[-1]["source_at"],"bars":len(rows),"open_quantity":quantity,"cash":cash,"cost_version":metadata.get("cost_version"),"strategy_hash":digest(strategy)})
    return {"metrics":result,"trades":trades,"curve":curve}

def qualification(trades, started, review_no, trial_no, settings, at):
    """One-sided bounded empirical Bernstein bound with summable alpha spending.

    Each independent date/event group contributes average trade P&L / risk unit.
    Upside is capped at one risk unit, never downside. A downside bound violation
    invalidates the test. This deliberately conservative gate can return no alpha.
    """
    elapsed=(datetime.fromisoformat(at)-datetime.fromisoformat(started)).total_seconds()/86400
    groups=defaultdict(list)
    risk=settings["capital"]*settings["max_position_fraction"]*1.1
    # Connected components merge both shared dates and shared settlement events.
    # A contract series spanning several dates cannot manufacture independence.
    parent={}
    def root(x):
        parent.setdefault(x,x)
        while parent[x]!=x:
            parent[x]=parent[parent[x]];x=parent[x]
        return x
    for t in trades:
        day='date:'+t['closed'][:10]
        if t.get('event_id'): parent[root('event:'+t['event_id'])]=root(day)
        else: root(day)
    for t in trades: groups[root('date:'+t['closed'][:10])].append((t["gross"]-2*t["costs"])/risk)
    values=[min(1.,statistics.mean(g)) for g in groups.values()]
    n=len(values)
    alpha=.05/(max(1,trial_no)*(max(1,trial_no)+1)*max(1,review_no)*(max(1,review_no)+1))
    lower=None
    if n>=30 and min(values)>=-1:
        variance=statistics.variance(values)
        log=math.log(2/alpha)
        lower=statistics.mean(values)-math.sqrt(2*variance*log/n)-14*log/(3*(n-1))
    reasons=[]
    if elapsed<30: reasons.append("Fewer than 30 calendar days")
    if len(trades)<100: reasons.append("Fewer than 100 completed paper trades")
    net=sum(t["gross"]-2*t["costs"] for t in trades)
    if net<=0: reasons.append("Nonpositive net P&L at doubled costs")
    if lower is None or lower<=0: reasons.append("Selection/review-adjusted grouped confidence bound is not positive")
    return {"passed":not reasons,"reasons":reasons,"calendar_days":elapsed,"trades":len(trades),"groups":n,"doubled_cost_net_usd":net,"lower_bound_risk_units":lower,"alpha":alpha,"method":"Bounded group-mean empirical Bernstein; alpha=0.05/[trial(trial+1)review(review+1)]; capped upside only","assumption":"Independent date/event groups; reviewer must reject unresolved cross-group dependence"}
