import asyncio
from datetime import datetime,timedelta,timezone
import json
import statistics
from .data import epoch, now
from .evaluation import asof, signal, fill, fee, qualification, settlement_release
from .store import uid, encode, digest

class Paper:
    def __init__(self,store,data,sandbox,notifier):
        self.store=store; self.data=data; self.sandbox=sandbox; self.notifier=notifier

    def release_cash(self):
        with self.store.transaction() as con:
            due=con.execute("SELECT * FROM cash_pending WHERE release_at<=?",(now(),)).fetchall()
            for item in due:
                con.execute("UPDATE balances SET cash=cash+? WHERE market=?",(item["amount"],item["market"]))
                con.execute("DELETE FROM cash_pending WHERE id=?",(item["id"],))

    async def tick(self):
        self.release_cash()
        self.store.execute("UPDATE opportunities SET active=0 WHERE expires<=?",(now(),))
        strategies=self.store.rows("SELECT p.*,c.strategy,c.market,c.review,c.trial,c.artifact,c.state FROM paper_strategies p JOIN candidates c ON p.candidate=c.id WHERE p.status!='retired'")
        for paper in strategies:
            try:
                position=self.store.one('SELECT instrument FROM positions WHERE candidate=?',(paper['candidate'],))
                instrument=position['instrument'] if position else json.loads(paper['strategy'])['instrument']
                snapshot=self.store.one('SELECT metadata FROM snapshots WHERE market=? AND instrument=? ORDER BY created DESC LIMIT 1',(paper['market'],instrument))
                # Calendar reviews use their registered cutoff, even during quote outages.
                await self.review(paper,json.loads(snapshot['metadata']) if snapshot else {})
                await self.observe(paper)
            except asyncio.CancelledError: raise
            except Exception as exc: self.store.event("paper_blocked","Forward observation waiting",{"candidate":paper["candidate"],"reason":str(exc)[:500]})
            await asyncio.sleep(0)

    async def observe(self,paper):
        strategy=json.loads(paper["strategy"])
        instrument=strategy["instrument"]
        current_position=self.store.one('SELECT * FROM positions WHERE candidate=?',(paper['candidate'],))
        if current_position: instrument=current_position['instrument']
        elif strategy.get('universe',{}).get('series'):
            universe=strategy['universe'];seen=set();eligible=[]
            for candidate in self.store.rows("SELECT * FROM snapshots WHERE market='predictions' ORDER BY created DESC"):
                if candidate['instrument'] in seen: continue
                seen.add(candidate['instrument'])
                rules=json.loads(candidate['metadata']).get('rules',{})
                remaining=epoch(rules['close_time'])-epoch(now()) if rules.get('close_time') else 0
                if rules.get('series_ticker')==universe['series'] and rules.get('strike_type')==universe['strike_type'] and rules.get('status') in ('active','open') and remaining>3600*strategy['parameters']['hold_bars']:
                    eligible.append((float(rules.get('volume_24h_fp') or 0),candidate['instrument']))
            if not eligible: return
            instrument=max(eligible)[1]
        strategy={**strategy,'instrument':instrument}
        snapshot=self.store.one("SELECT * FROM snapshots WHERE market=? AND instrument=? ORDER BY created DESC LIMIT 1",(paper["market"],instrument))
        if not snapshot: return
        metadata=json.loads(snapshot["metadata"])
        provider_id=metadata.get('universe_membership',{}).get('provider_id')
        if strategy.get('provider_id') and provider_id!=strategy['provider_id']:
            raise ValueError('Instrument identity changed; existing paper strategy cannot use the new listing')
        member=self.store.one('SELECT provider_id,eligible FROM universe_instruments WHERE market=? AND instrument=?',(paper['market'],instrument))
        if member and strategy.get('provider_id') and member['provider_id']!=strategy['provider_id']:
            raise ValueError('Provider catalog changed this instrument identity; paper observation is blocked')
        position=self.store.one('SELECT * FROM positions WHERE candidate=?',(paper['candidate'],))
        if position and paper['market']=='predictions' and metadata.get('rules',{}).get('close_time','9999')<=now():
            from .data import KALSHI,quote
            try: final=await self.data.fetcher.json(f'{KALSHI}/markets/{quote(instrument)}')
            except Exception: final=await self.data.fetcher.json(f'{KALSHI}/historical/markets/{quote(instrument)}')
            contract=final.get('market',{})
            if contract.get('status') in ('settled','finalized') and contract.get('result') in ('yes','no'):
                payout=1. if contract['result']=='yes' else 0.
                self.exit_position(position,{'bid':payout,'ask':payout,'bid_size':position['quantity'],'source_at':now(),'settlement_record':contract},metadata,settlement=payout)
                self.store.artifact('settlement',{'candidate':paper['candidate'],'contract':contract,'payout':payout})
                return
        observations=asof(self.data.read(snapshot["id"]),now())
        if not observations: return
        bar=observations[-1]
        interval=metadata.get("interval_seconds",3600)
        if epoch(now())-epoch(bar["available_at"])>interval*2: return
        await self.data.refresh_quote(paper["market"],instrument,metadata)
        quote=self.store.one("SELECT * FROM quotes WHERE instrument=?",(instrument,))
        if not quote or not 0<=epoch(now())-epoch(quote["source_at"])<=self.store.get("settings")["max_quote_age_seconds"]: return
        target=self.store.get("paper_signal:"+paper["candidate"],0)
        bar_key=instrument+':'+bar['source_at']
        if paper["last_bar"]!=bar_key:
            next_worker_state=None
            if strategy.get("code"):
                async with self.sandbox.worker(strategy["code"],strategy.get('worker_image')) as worker:
                    worker.state=self.store.get("paper_worker:"+paper["candidate"],{})
                    target=await worker.observe(observations,strategy["parameters"],now())
                    next_worker_state=worker.state
            else:
                from .features import frozen_context,context_at
                context=frozen_context(self.store,self.data,snapshot,strategy['kind'],now())
                target=signal(strategy,observations,context_at(context,observations,now()))
            if not isinstance(target,(int,float)) or not 0<=target<=1: raise ValueError("Invalid forward target")
            with self.store.transaction() as con:
                con.execute('INSERT OR REPLACE INTO kv VALUES (?,?)',('paper_signal:'+paper['candidate'],encode(target)))
                if next_worker_state is not None: con.execute('INSERT OR REPLACE INTO kv VALUES (?,?)',('paper_worker:'+paper['candidate'],encode(next_worker_state)))
                con.execute("UPDATE paper_strategies SET last_bar=? WHERE candidate=?",(bar_key,paper["candidate"]))
        episode_key="episode:"+paper["candidate"]
        episode=self.store.get(episode_key)
        if not target:
            self.store.set(episode_key,None)
            self.store.execute("UPDATE opportunities SET active=0 WHERE candidate=?",(paper["candidate"],))
        elif not episode or not episode.startswith(paper['candidate']+':'+instrument+':'):
            episode=paper["candidate"]+":"+instrument+':'+bar["source_at"]
            self.store.set(episode_key,episode)
        position=self.store.one("SELECT * FROM positions WHERE candidate=?",(paper["candidate"],))
        if position and (not target or position["due"]<=now()):
            self.exit_position(position,quote,metadata)
            position=self.store.one("SELECT * FROM positions WHERE candidate=?",(paper["candidate"],))
        if target and not position:
            if self.store.get('universe:'+paper['market'],{}).get('artifact') and (not member or not member['eligible']): return
            await self.opportunity(paper,strategy,metadata,quote,episode,target)
            # Exactly one paper order per signal bar, across crash/restart/Resume.
            self.enter_position(paper,strategy,metadata,quote,bar_key,target)

    def enter_position(self,paper,strategy,metadata,quote,bar,target):
        settings=self.store.get("settings"); market=paper["market"]
        key=paper["candidate"]+":"+bar
        with self.store.transaction() as con:
            if con.execute("SELECT 1 FROM kv WHERE key=?",("paper_order:"+key,)).fetchone(): return
            cash=con.execute("SELECT cash FROM balances WHERE market=?",(market,)).fetchone()[0]
            price=quote["ask"]
            cap=settings["capital"]*settings["max_position_fraction"]*target
            execution=fill(market,"buy",min(cap,cash)/(price*(1+metadata.get("fee_rate",.008))),price,quote["ask_size"],min(cash,cap),metadata)
            if not execution: return
            opened=now(); cost=execution["notional"]+execution["fee"]
            if cost>settings["capital"]*settings["max_position_fraction"]: return
            due=(datetime.fromisoformat(opened)+timedelta(seconds=metadata.get("interval_seconds",3600)*strategy["parameters"]["hold_bars"])).isoformat()
            con.execute("INSERT INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",(uid("pos_"),paper["candidate"],market,strategy["instrument"],execution["quantity"],price,cost,execution["fee"],opened,metadata.get("event_id"),due,key))
            con.execute("UPDATE balances SET cash=cash-? WHERE market=?",(cost,market))
            con.execute("INSERT INTO kv VALUES (?,?)",("paper_order:"+key,encode({"opened":opened,"quote":quote,"cost_version":metadata.get("cost_version")})))

    def exit_position(self,position,quote,metadata,settlement=None):
        market=position["market"]
        execution=fill(market,"sell",position["quantity"],quote["bid"],quote["bid_size"],0,metadata) if settlement is None else {"quantity":position["quantity"],"price":settlement,"notional":settlement*position["quantity"],"fee":0}
        if not execution: return
        fraction=execution["quantity"]/position["quantity"]
        entry_evidence=self.store.get('paper_order:'+position['order_key'],{})
        entry_quote=entry_evidence.get('quote',{})
        entry_mid=(entry_quote.get('bid',position['entry'])+entry_quote.get('ask',position['entry']))/2
        exit_mid=settlement if settlement is not None else (quote['bid']+quote['ask'])/2
        gross=(exit_mid-entry_mid)*execution['quantity']
        costs=position['fee']*fraction+execution['fee']+execution['quantity']*((position['entry']-entry_mid)+(exit_mid-execution['price']))
        trade_id=uid("trade_"); closed=now()
        evidence={"quote":quote,"settlement":settlement,"cost_version":metadata.get("cost_version"),"partial":fraction<1}
        with self.store.transaction() as con:
            con.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",(trade_id,position["candidate"],market,position["instrument"],execution["quantity"],position["entry"],execution["price"],gross,costs,gross-costs,position["opened"],closed,position["event_id"],encode(evidence)))
            amount=execution["notional"]-execution["fee"]
            if market=="equities": con.execute("INSERT INTO cash_pending VALUES (?,?,?,?)",(uid(),market,amount,settlement_release(closed)))
            else: con.execute("UPDATE balances SET cash=cash+? WHERE market=?",(amount,market))
            if fraction>=1-1e-9: con.execute("DELETE FROM positions WHERE id=?",(position["id"],))
            else: con.execute("UPDATE positions SET quantity=quantity-?,cost=cost*?,fee=fee*? WHERE id=?",(execution["quantity"],1-fraction,1-fraction,position["id"]))

    async def review(self,paper,metadata):
        dates=json.loads(paper["review_dates"]); index=paper["next_review"]
        if index>=len(dates):
            last=datetime.fromisoformat(dates[-1]); dates.extend((last+timedelta(days=7*i)).isoformat() for i in range(1,53))
            self.store.execute("UPDATE paper_strategies SET review_dates=? WHERE candidate=?",(encode(dates),paper["candidate"]))
            self.store.artifact("review_schedule_extension",{"candidate":paper["candidate"],"dates":dates[index:]})
        if dates[index]>now(): return
        trades=self.completed_trades(paper['candidate'],dates[index])
        result=qualification(trades,paper["started"],index+1,paper["trial"],self.store.get("settings"),dates[index])
        review=self.store.one("SELECT content FROM artifacts WHERE id=?",(paper["review"],))
        integrity=json.loads(review["content"]) if review else {}
        if integrity.get("verdict")!="pass" or not integrity.get("dependence_assessment"):
            result["reasons"].append("Integrity and dependence review missing")
        if not metadata or not metadata.get('cost_version'):
            result['reasons'].append('Market metadata and cost version unavailable')
        if paper["market"] in ('predictions','crypto') and not metadata.get("fee_verified"):
            result["reasons"].append("Current venue fee schedule remains unverified")
        if paper["market"]=="equities" and metadata.get("corporate_actions",{}).get("status")=="unverified":
            result["reasons"].append("Corporate actions are unverified")
        result["passed"]=not result["reasons"]
        result["cost_version"]=metadata.get("cost_version")
        result['cutoff']=dates[index]
        artifact=self.store.artifact("qualification_review",result,parent=paper["artifact"])
        qualified_until=(datetime.fromisoformat(dates[index])+timedelta(days=7)).isoformat() if result["passed"] else None
        with self.store.transaction() as con:
            con.execute("INSERT OR IGNORE INTO qualification_reviews VALUES (?,?,?,?)",(paper["candidate"],index+1,dates[index],artifact))
            con.execute("UPDATE paper_strategies SET next_review=?,qualified_until=?,qualification=?,status=? WHERE candidate=?",(index+1,qualified_until,encode(result),"qualified" if result["passed"] else "observing",paper["candidate"]))
            con.execute("UPDATE candidates SET state=? WHERE id=?",("Paper Qualified" if result["passed"] else "Paper Observation",paper["candidate"]))

    async def opportunity(self,paper,strategy,metadata,quote,episode,target=1.):
        paper=self.store.one("SELECT * FROM paper_strategies WHERE candidate=?",(paper["candidate"],))
        if paper["status"]!="qualified" or not paper["qualified_until"] or paper["qualified_until"]<=now(): return
        stats=json.loads(paper["qualification"])
        settings=self.store.get("settings"); market=strategy["market"]
        cash=self.store.one("SELECT cash FROM balances WHERE market=?",(market,))["cash"]
        risk=min(cash,settings["capital"]*settings["max_position_fraction"]*target)
        proposal=fill(market,"buy",risk/(quote["ask"]*(1+metadata.get("fee_rate",.008))),quote["ask"],quote["ask_size"],risk,metadata)
        if not proposal: return
        # The current quote may change execution costs, but the estimated edge
        # comes only from the last pre-registered qualification evidence.
        if not stats.get('cutoff'): return
        trades=self.completed_trades(paper['candidate'],stats['cutoff'])
        total_notional=sum(t['entry_notional'] for t in trades)
        current_cost=2*fee(market,quote['ask'],proposal['quantity'],metadata.get('fee_rate',.008))+(quote['ask']-quote['bid'])*proposal['quantity']
        expected=(sum(t['gross'] for t in trades)/total_notional*proposal['notional']-2*current_cost) if total_notional else 0
        historical_cost_rate=sum(t['costs'] for t in trades)/total_notional if total_notional else 0
        extra_cost=max(0,2*(current_cost-historical_cost_rate*proposal['notional']))
        scale=min(1,proposal['notional']/max((t['entry_notional'] for t in trades),default=1))
        lower=(stats.get("lower_bound_risk_units") or 0)*settings["capital"]*settings["max_position_fraction"]*1.1*scale-extra_cost
        fields={"candidate":paper["candidate"],"instrument":strategy["instrument"],"episode":episode,
            "paper_qualified":True,"integrity_pass":True,"qualification_valid":stats.get("passed",False) and stats.get("cost_version")==metadata.get("cost_version"),
            "trigger":True,"venue_eligible":settings["venue_eligible"][market],"cost_verified":market=='equities' or metadata.get("fee_verified",False),
            "liquidity_ok":proposal["quantity"]<=quote["ask_size"],"sizing_ok":proposal["notional"]+proposal["fee"]<=risk,"capital_ok":cash>=proposal["notional"]+proposal["fee"],
            "fresh_executable_quote":bool(quote["executable"]),"quote_at":quote["source_at"],"entry":quote["ask"],"quantity":proposal["quantity"],
            "expected_net_usd":expected,"lower_bound_net_usd":lower,"risk_usd":proposal["notional"]+proposal["fee"],
            "entry_condition":f"Frozen {strategy['kind']} trigger; entry at or below ${quote['ask']:.6g}",
            "expires":(datetime.fromisoformat(quote["source_at"])+timedelta(seconds=settings["max_quote_age_seconds"])).isoformat(),"qualification":stats,
            "evidence":"/api/experiments/"+paper["candidate"]}
        result=await self.notifier.consider(fields)
        if result.get("opportunity"):
            self.store.enqueue("explanation","explanation",{"id":result["opportunity"],**fields},result["opportunity"]+":explanation")

    def completed_trades(self,candidate,cutoff):
        # Partial exits are fills, not independent completed trades. Include only
        # fully closed position episodes and consolidate their cost accounting.
        return self.store.rows("""SELECT t.candidate,t.instrument,t.opened,max(t.closed) AS closed,
            sum(t.gross) AS gross,sum(t.costs) AS costs,sum(t.net) AS net,sum(t.quantity) AS quantity,
            sum(t.entry*t.quantity) AS entry_notional,t.event_id
            FROM trades t WHERE t.candidate=? AND t.closed<=?
            AND NOT EXISTS (SELECT 1 FROM positions p WHERE p.candidate=t.candidate AND p.opened=t.opened AND p.instrument=t.instrument)
            AND NOT EXISTS (SELECT 1 FROM trades later WHERE later.candidate=t.candidate AND later.opened=t.opened AND later.instrument=t.instrument AND later.closed>?)
            GROUP BY t.candidate,t.opened,t.instrument ORDER BY closed""",(candidate,cutoff,cutoff))

    def portfolio(self):
        balances=self.store.rows("SELECT * FROM balances")
        positions=self.store.rows("SELECT p.*,q.bid,q.source_at AS quote_at FROM positions p LEFT JOIN quotes q ON p.instrument=q.instrument")
        trades=self.store.rows("SELECT * FROM trades ORDER BY closed DESC LIMIT 200")
        totals=self.store.one("SELECT coalesce(sum(net),0) AS net,count(*) AS trades FROM trades")
        return {"balances":balances,"positions":positions,"trades":trades,"totals":totals,"pending_settlement":self.store.rows("SELECT * FROM cash_pending"),"strategies":self.store.rows("SELECT * FROM paper_strategies"),"equity":sum(b["cash"] for b in balances)+sum(p["quantity"]*(p["bid"] if p["bid"] is not None else p["entry"]) for p in positions)+sum(p["amount"] for p in self.store.rows("SELECT amount FROM cash_pending"))}
