"""Four focused contracts; no model matrix, broad simulations or soak tests."""
import asyncio
from copy import deepcopy
from datetime import datetime,timedelta,timezone
import json
import time
import pytest
from shlumstreet.config import DEFAULTS,PROMPT_VERSION
from shlumstreet.store import Store,now,encode
from shlumstreet.evaluation import fee,fill,assert_observations,evaluate,qualification,settlement_release
from shlumstreet.codex import Codex,QuotaExhausted,ModelUnavailable
from shlumstreet.runtime import Runtime
from shlumstreet.notifications import Notifier

def test_accounting_and_lookahead(tmp_path):
    assert fee('predictions',.42,10,.07)==.18
    execution=fill('equities','buy',10,100,3,500,{'fee_rate':.001})
    assert execution=={'quantity':3.,'price':100,'fee':.3,'notional':300.}
    assert fill('crypto','buy',.00001,10000,1,500,{'identity':{'ordermin':'.001','lot_decimals':6},'fee_rate':.008}) is None
    assert settlement_release('2026-07-02T16:00:00+00:00').startswith('2026-07-06')
    start=datetime(2026,1,1,tzinfo=timezone.utc)
    rows=[{'source_at':(start+timedelta(hours=i)).isoformat(),'available_at':(start+timedelta(hours=i+1)).isoformat(),'arrived_at':now(),'instrument':'TEST','open':100+i,'high':102+i,'low':99+i,'close':101+i,'volume':10000} for i in range(60)]
    with pytest.raises(ValueError,match='Look-ahead'): assert_observations([rows[1]],rows[1]['source_at'])
    class PrefixWorker:
        async def observe(self,history,parameters,decision):
            assert_observations(history,decision)
            assert max(r['source_at'] for r in history)<decision
            return 1.
    result=asyncio.run(evaluate({'market':'crypto','kind':'momentum','parameters':{'hold_bars':4}},rows,{'fee_rate':.008,'interval_seconds':3600},deepcopy(DEFAULTS),worker=PrefixWorker()))
    assert result['metrics']['trades']>0
    assert result['metrics']['doubled_cost_net_usd']<result['metrics']['net_usd']
    assert all(abs(t['gross']-t['costs']-t['net'])<1e-8 for t in result['trades'])
    store=Store(tmp_path)
    runtime=Runtime(store)
    paper={'candidate':'c','market':'crypto'}
    strategy={'instrument':'TEST','parameters':{'hold_bars':1}}
    quote={'ask':100.,'bid':99.,'ask_size':10.,'bid_size':2.,'source_at':now()}
    meta={'fee_rate':.001,'interval_seconds':3600}
    runtime.paper.enter_position(paper,strategy,meta,quote,'bar',1)
    position=store.one('SELECT * FROM positions')
    assert position and position['cost']<=500
    runtime.paper.exit_position(position,{**quote,'bid':105.,'ask':106.},meta)
    assert len(runtime.paper.completed_trades('c',now()))==0
    position=store.one('SELECT * FROM positions')
    runtime.paper.exit_position(position,{**quote,'bid':105.,'ask':106.,'bid_size':100.},meta)
    completed=runtime.paper.completed_trades('c',now())
    assert len(completed)==1
    assert store.one('SELECT count(*) AS n FROM trades')['n']==2
    assert completed[0]['costs']>1  # Spread included, and doubled by qualification.
    assert abs(store.one("SELECT cash FROM balances WHERE market='crypto'")['cash']-DEFAULTS['capital']/3-completed[0]['net'])<1e-7
    asyncio.run(runtime.data.fetcher.close())

def test_qualification_is_forward_and_grouped(tmp_path):
    start=datetime(2026,1,1,tzinfo=timezone.utc)
    trades=[{'closed':(start+timedelta(days=i//4)).isoformat(),'gross':5.,'costs':.5,'event_id':'related-event'} for i in range(120)]
    result=qualification(trades,start.isoformat(),1,100,DEFAULTS,(start+timedelta(days=40)).isoformat())
    assert result['groups']==1 and not result['passed']
    assert result['alpha']<.05/100
    assert not qualification(trades[:99],start.isoformat(),1,1,DEFAULTS,(start+timedelta(days=29)).isoformat())['passed']
    async def outage_review():
        store=Store(tmp_path);runtime=Runtime(store)
        began=(datetime.now(timezone.utc)-timedelta(days=40)).isoformat()
        cutoff=(datetime.now(timezone.utc)-timedelta(days=1)).isoformat()
        strategy={'market':'crypto','instrument':'NO-DATA','kind':'momentum','parameters':{'lookback':3,'threshold':.01,'hold_bars':3}}
        store.execute("INSERT INTO candidates(id,market,strategy,state,trial) VALUES ('outage','crypto',?,'Paper Observation',1)",(encode(strategy),))
        store.execute("INSERT INTO paper_strategies(candidate,started,review_dates,status) VALUES ('outage',?,?,'observing')",(began,encode([cutoff])))
        await runtime.paper.tick()
        assert store.one('SELECT count(*) AS n FROM qualification_reviews')['n']==1
        paper=store.one("SELECT qualification,status FROM paper_strategies WHERE candidate='outage'")
        result=json.loads(paper['qualification'])
        assert result['cutoff']==cutoff and paper['status']=='observing'
        assert 'Market metadata and cost version unavailable' in result['reasons']
        assert store.one('SELECT count(*) AS n FROM notifications')['n']==0
        await runtime.close()
    asyncio.run(outage_review())

def test_notification_contract(tmp_path):
    async def scenario():
        store=Store(tmp_path); sent=[]
        async def sender(fields,root): sent.append(fields); return True,'captured fixture'
        notifier=Notifier(store,sender)
        current=now()
        good={key:True for key in ('paper_qualified','integrity_pass','qualification_valid','trigger','venue_eligible','cost_verified','liquidity_ok','sizing_ok','capital_ok','fresh_executable_quote')}
        good.update(candidate='c',instrument='TEST',episode='episode-1',expected_net_usd=3.,lower_bound_net_usd=1.,risk_usd=100.,entry=10.,quantity=10.,quote_at=current,expires=(datetime.fromisoformat(current)+timedelta(seconds=15)).isoformat(),entry_condition='fixture')
        for invalid in ({**good,'paper_qualified':False},{**good,'quote_at':'2020-01-01T00:00:00+00:00'},{'event':'quota_exhausted'},{'event':'worker_failure'},{'event':'progress'},{**good,'fresh_executable_quote':False},{**good,'cost_verified':False},{**good,'quantity':-1},{**good,'expected_net_usd':'invalid'},{**good,'quote_at':None}):
            assert not (await notifier.consider(invalid))['notified']
        assert not sent
        assert (await notifier.consider(good))['notified']
        resumed=Notifier(Store(tmp_path),sender)
        assert not (await resumed.consider(good))['notified']
        assert len(sent)==1
    asyncio.run(scenario())

def test_orchestration_routing_rejection_quota_stop_resume(tmp_path):
    assert isinstance(Codex._error({'codexErrorInfo':'usageLimitExceeded','message':'Allowance exhausted'}),QuotaExhausted)
    async def scenario():
        store=Store(tmp_path)
        class Fake:
            account={'type':'chatgpt'};catalog=[];error=None
            def __init__(self): self.calls=[];self.mode='reject';self.started=asyncio.Event();self.cancelled=0
            async def setup(self): return {'ready':True,'account':self.account,'models':[],'limits':{},'error':None}
            def resolve(self,stage,frozen=None):
                value=frozen or store.get('settings')['models'][stage]
                if value['model']=='missing': raise ModelUnavailable('unavailable')
                return {'model':value['model'] or 'catalog-default','effort':value['effort'] or 'low'}
            async def run(self,stage,prompt,schema,selection,job_id=None):
                self.calls.append(selection);self.started.set()
                if self.mode=='quota': raise QuotaExhausted('fixture')
                if self.mode=='wait': await asyncio.Event().wait()
                if self.mode=='network': raise ConnectionError('transient fixture')
                content={'mechanism':'A falsifiable fixture','sources':['https://www.sec.gov/fixture'],'limitations':[]} if stage=='source' else {'verdict':'reject','findings':[{'check':'cost','evidence':'fixture evidence','blocking':True}],'dependence_assessment':'Insufficient groups','reproducible':True}
                return {'content':content,'provenance':{**selection,'usage':{'total':{'totalTokens':12}},'prompt_version':'fixture'}}
            async def cancel_all(self): self.cancelled+=1
            async def close(self): pass
        fake=Fake();runtime=Runtime(store,provider=fake)
        async def ready(): return {'ready':True,'detail':'fixture'}
        async def noop(): pass
        async def collector(): await asyncio.Event().wait()
        runtime.sandbox.setup=ready;runtime.sandbox.stop=noop;runtime.collector=collector
        advance=runtime.research.advance;allocate=runtime.research.allocate
        runtime.research.allocate=noop;runtime.research.advance=noop;runtime.paper.tick=noop
        settings=store.get('settings');settings['models']['review']={'model':'review-model','effort':'high'};store.set('settings',settings)
        bundle=store.artifact('review_bundle',{'fixture':'frozen'})
        store.execute("INSERT INTO batches(id,status) VALUES ('b','review')")
        store.execute("INSERT INTO candidates(id,state,batch) VALUES ('c','Proposed','b')")
        payload={'candidate':'c','batch':'b','bundle':bundle}
        ident=store.enqueue('review','review',payload,'review:1');job=store.reserve()
        await runtime.run_job(job)
        assert fake.calls[-1]=={'model':'review-model','effort':'high'}
        assert store.one("SELECT state FROM candidates WHERE id='c'")['state']=='Rejected'
        assert store.one('SELECT status FROM jobs WHERE id=?',(ident,))['status']=='completed'
        settings['models']['review']['model']='missing';store.set('settings',settings)
        ident2=store.enqueue('review','review',payload,'review:missing');await runtime.run_job(store.reserve())
        assert store.one('SELECT status FROM jobs WHERE id=?',(ident2,))['status']=='waiting'
        settings['models']['review']['model']='review-model';store.set('settings',settings)
        store.execute("UPDATE jobs SET status='ready' WHERE id=?",(ident2,));fake.mode='quota'
        await runtime.run_job(store.reserve())
        await asyncio.sleep(.05)
        assert store.get('session')['status']=='quota_paused'
        await runtime.setup()
        assert store.get('session')['status']=='quota_paused'
        fake.mode='wait';fake.started.clear()
        await runtime.start(resume=True)
        await asyncio.wait_for(fake.started.wait(),2)
        settings['models']['review']={'model':'new-review-model','effort':'low'};store.set('settings',settings)
        t=time.monotonic();await runtime.stop()
        assert time.monotonic()-t<10
        assert store.get('session')['status']=='stopped'
        assert not runtime.codex is None and fake.cancelled>0
        assert store.one('SELECT status FROM jobs WHERE id=?',(ident2,))['status']=='ready'
        fake.mode='reject';fake.started.clear();await runtime.start(resume=True)
        await asyncio.wait_for(fake.started.wait(),2);await asyncio.sleep(.05);await runtime.stop()
        assert store.one('SELECT count(*) AS n FROM jobs WHERE dedupe=?',('review:missing',))['n']==1
        assert store.one('SELECT status FROM jobs WHERE id=?',(ident,))['status']=='completed'
        assert fake.calls[-1]=={'model':'review-model','effort':'high'}
        assert store.one('SELECT failures FROM jobs WHERE id=?',(ident2,))['failures']==0

        # A transient failure must keep its batch alive. Resumptions are not failures.
        store.execute("INSERT INTO batches(id,status) VALUES ('retry-batch','open')")
        family=store.one("SELECT * FROM families WHERE id='crypto_momentum'")
        source_payload={'batch':'retry-batch','family':family,'mode':'hypothesis'}
        retry_id=store.enqueue('source','source',source_payload,'source:retry')
        store.execute('UPDATE jobs SET attempts=12 WHERE id=?',(retry_id,))
        fake.mode='network';await runtime.run_job(store.reserve())
        assert store.one('SELECT status,failures FROM jobs WHERE id=?',(retry_id,))=={'status':'retry','failures':1}
        await advance()
        assert store.one("SELECT status FROM batches WHERE id='retry-batch'")['status']=='open'
        assert store.reserve() is None  # Backoff is durable, not a busy retry loop.

        # Interrupt downstream processing after the provider output was saved.
        async def interrupted_discovery(url): raise ConnectionError('source transport interrupted')
        runtime.data.discover=interrupted_discovery
        store.execute("UPDATE jobs SET retry_at='2000-01-01' WHERE id=?",(retry_id,))
        fake.mode='reject';await runtime.run_job(store.reserve())
        assert store.one('SELECT failures FROM jobs WHERE id=?',(retry_id,))['failures']==2
        calls=len(fake.calls)
        settings['models']['source']['model']='missing';store.set('settings',settings)
        async def restored_discovery(url): return None
        runtime.data.discover=restored_discovery
        store.execute("UPDATE jobs SET retry_at='2000-01-01' WHERE id=?",(retry_id,))
        await runtime.run_job(store.reserve())
        assert len(fake.calls)==calls  # Saved output needs no new turn or current model.
        assert store.one('SELECT status,model,prompt_version FROM jobs WHERE id=?',(retry_id,))=={'status':'completed','model':'catalog-default','prompt_version':PROMPT_VERSION}
        assert store.one("SELECT count(*) AS n FROM artifacts WHERE kind='ai_source'")['n']==1
        assert store.one("SELECT count(*) AS n FROM jobs WHERE dedupe='retry-batch:hypothesis'")['n']==1
        # Waiting code work must not multiply or block independent numeric work.
        start=datetime(2026,1,1,tzinfo=timezone.utc)
        rows=[{'source_at':(start+timedelta(hours=4*i)).isoformat(),'available_at':(start+timedelta(hours=4*i+4)).isoformat(),'arrived_at':now(),'instrument':'A','open':100.,'high':101.,'low':99.,'close':100.,'volume':1000.} for i in range(240)]
        first=runtime.data.freeze('crypto','A',rows,{'interval_seconds':14400})
        campaign=runtime.research.campaign(store.one('SELECT * FROM snapshots WHERE id=?',(first,)),family)
        store.execute("INSERT INTO batches(id,campaign,family,status,allocation_kind) VALUES ('blocked-campaign',?,?,'waiting','coding')",(campaign['id'],family['id']))
        store.set('allocation_count',1)  # The preferred next mode is coding.
        await allocate()
        assert store.one("SELECT count(*) AS n FROM batches WHERE campaign=? AND status='waiting'",(campaign['id'],))['n']==1
        assert store.one("SELECT allocation_kind FROM batches WHERE campaign=? AND status='open'",(campaign['id'],))['allocation_kind']=='numeric'
        second=runtime.data.freeze('crypto','B',[{**row,'instrument':'B'} for row in rows],{'interval_seconds':14400})
        await allocate()
        assert store.one("SELECT count(*) AS n FROM batches b JOIN campaigns c ON b.campaign=c.id WHERE c.snapshot=? AND b.status='open'",(second,))['n']==1
        assert store.one('SELECT count(*) AS n FROM notifications')['n']==0
        await runtime.close()
    asyncio.run(scenario())
