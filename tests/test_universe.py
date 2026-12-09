"""Bounded discovery/rotation checks; no broad market scan or real inference."""
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import pytest
from shlumstreet.data import DataHub, DataBlocked, epoch
from shlumstreet.paper import Paper
from shlumstreet.store import Store, encode, now
from shlumstreet.universe import Universe, normalize_catalog


def pair(symbol, **changes):
    return {'altname':symbol,'wsname':symbol[:-3]+'/USD','aclass_base':'currency','base':symbol[:-3],
            'quote':'ZUSD','status':'online','lot_decimals':6,'ordermin':'.001','fees':[[0,.4]],**changes}


def asset(symbol, **changes):
    return {'id':'asset-'+symbol,'symbol':symbol,'name':symbol,'class':'us_equity','status':'active','tradable':True,**changes}


def test_catalog_scope_rotation_resume_and_paper_priority(tmp_path):
    async def scenario():
        store=Store(tmp_path)
        settings=store.get('settings');settings['coverage'].update(equities=2,crypto=2)
        settings.update(equities=['SEED_ONLY'],crypto=['SEEDUSD']);store.set('settings',settings)
        stocks=[asset('A'),asset('B'),asset('C'),asset('D'),asset('E'),asset('HALT',tradable=False),asset('OLD',status='inactive')]
        crypto={'error':[],'result':{name:pair(name) for name in ['AAAUSD','BBBUSD','CCCUSD','DDDUSD','ZZZUSD']}}
        crypto['result'].update(FIAT=pair('EURUSD',base='ZEUR'),CROSS=pair('AAAEUR',quote='ZEUR'),TOKEN=pair('STOCKUSD',aclass_base='tokenized_asset'),HALT=pair('HALTUSD',status='cancel_only'))
        class Fake:
            def __init__(self):self.calls=[]
            async def json(self,url,**kwargs):self.calls.append((url,kwargs));return deepcopy(crypto if 'kraken' in url else stocks)
        fake=Fake();universe=Universe(store,fake,lambda:{'fixture':'only'})
        await universe.refresh('equities');await universe.refresh('crypto')
        assert len(universe.members('equities'))==5 and len(universe.members('crypto'))==5
        assert fake.calls[0][1]['params']=={'status':'active','asset_class':'us_equity'}
        assert fake.calls[1][1]['params']=={'aclass_base':'currency'}
        first=universe.batch('equities');assert [row['instrument'] for row in first]==['A','B']
        universe.complete('equities','A',True)
        resumed=Universe(Store(tmp_path),fake,lambda:{})
        assert [row['instrument'] for row in resumed.batch('equities')]==['B']
        resumed.complete('equities','B',False)
        second=resumed.batch('equities');assert [row['instrument'] for row in second]==['C','D']
        for row in second:resumed.complete('equities',row['instrument'],True)
        assert resumed.batch('equities')[0]['instrument']=='E'
        # A paper instrument gets maintenance while every other instrument rotates.
        strategy={'market':'crypto','instrument':'ZZZUSD','kind':'momentum','parameters':{}}
        store.execute("INSERT INTO candidates(id,market,strategy) VALUES ('paper','crypto',?)",(encode(strategy),))
        store.execute("INSERT INTO paper_strategies(candidate,status) VALUES ('paper','observing')")
        visited=set()
        for _ in range(4):
            batch=resumed.batch('crypto');assert len(batch)==2 and any(row['instrument']=='ZZZUSD' for row in batch)
            visited.update(row['instrument'] for row in batch)
            for row in batch:resumed.complete('crypto',row['instrument'],True)
        assert visited=={'AAAUSD','BBBUSD','CCCUSD','DDDUSD','ZZZUSD'}
        await resumed.refresh('crypto');assert len(fake.calls)==2  # Daily cached catalog.
        del crypto['result']['AAAUSD'];crypto['result']['NEWUSD']=pair('NEWUSD')
        await resumed.refresh('crypto',force=True)
        assert store.one("SELECT eligible FROM universe_instruments WHERE instrument='AAAUSD'")['eligible']==0
        assert 'NEWUSD' in {row['instrument'] for row in resumed.batch('crypto')}
        summary=resumed.summary()['crypto'];assert summary['eligible']==5 and summary['batch_limit']==2
        assert summary['paper_instruments']==1
        settings['universe_mode']['crypto']='manual';settings['crypto']=['CCCUSD'];store.set('settings',settings)
        assert {row['instrument'] for row in resumed.members('crypto')}=={'CCCUSD'}
        assert {row['instrument'] for row in resumed.batch('crypto')}=={'CCCUSD','ZZZUSD'}
        assert store.one('SELECT count(*) AS n FROM notifications')['n']==0
    asyncio.run(scenario())


def test_collectors_visit_new_symbols_isolate_failures_and_preserve_identity(tmp_path,monkeypatch):
    async def scenario():
        store=Store(tmp_path);data=DataHub(store)
        settings=store.get('settings');settings['coverage'].update(crypto=2,equities=2);store.set('settings',settings)
        store.set('kraken_fee_schedule',{'rate':.008,'verified_at':now(),'source':'https://www.kraken.com/features/fee-schedule','hash':'fixture'})
        began=datetime(2026,1,1,tzinfo=timezone.utc)
        candles=[[int((began+timedelta(hours=4*i)).timestamp()),'100','102','99','101','101','1000',10] for i in range(12)]
        stock_bars=[{'t':(began+timedelta(hours=i)).isoformat(),'o':100,'h':102,'l':99,'c':101,'v':1000} for i in range(12)]
        calls=[];interrupt=True
        async def request(url,params=None,**kwargs):
            nonlocal interrupt
            calls.append((url,params))
            if url.endswith('/AssetPairs'):return {'error':[],'result':{s:pair(s) for s in ['AAAUSD','BBBUSD','CCCUSD']}}
            if url.endswith('/OHLC'):
                if params['pair']=='AAAUSD':raise DataBlocked('Fixture bad symbol')
                return {'error':[],'result':{params['pair']:candles,'last':candles[-1][0]}}
            if url.endswith('/v2/assets'):return [asset(s) for s in ['NEW_A','NEW_B','NEW_C']]
            if '/NEW_B/bars' in url and interrupt:
                interrupt=False;raise asyncio.CancelledError()
            if url.endswith('/bars'):return {'bars':stock_bars,'next_page_token':None}
            if '/corporate-actions' in url:return {'corporate_actions':{}}
            if url.endswith('company_tickers.json'):return {'1':{'ticker':'NEW_B','cik_str':1}}
            if '/submissions/' in url:return {'filings':{'recent':{'accessionNumber':['event'],'acceptanceDateTime':[began.isoformat()],'form':['8-K'],'primaryDocument':['event.htm']}}}
            raise AssertionError('Unexpected provider call: '+url)
        monkeypatch.setattr(data.fetcher,'json',request)
        monkeypatch.setattr(data,'alpaca_headers',lambda:{'fixture':'only'})
        data.universe.alpaca_headers=data.alpaca_headers
        await data.crypto()
        assert store.one("SELECT id FROM snapshots WHERE instrument='BBBUSD'")
        assert store.one("SELECT status FROM sources WHERE id='kraken_AAAUSD'")['status']=='blocked'
        await data.crypto()
        assert store.one("SELECT id FROM snapshots WHERE instrument='CCCUSD'")
        with pytest.raises(asyncio.CancelledError):await data.equities()
        assert store.get('coverage_batch:equities')['remaining']==['NEW_B']
        await data.equities()
        assert not store.get('coverage_batch:equities')['remaining']
        assert sum('/NEW_A/bars' in url for url,_ in calls)==1  # Resume did not repeat it.
        monkeypatch.setenv('SEC_USER_AGENT','ShlumStreet fixture contact@example.invalid')
        await data.sec()
        assert store.one("SELECT id FROM snapshots WHERE market='filings'")
        stock=store.one("SELECT * FROM snapshots WHERE instrument='NEW_B'")
        metadata=json.loads(stock['metadata'])
        assert metadata['identity']['id']=='asset-NEW_B' and metadata['universe_membership']['catalog_artifact']
        observed=data.read(stock['id'])
        assert all(epoch(row['available_at'])-epoch(row['source_at'])==4500 for row in observed)
        # A reused ticker keeps its old immutable snapshot and starts a separate history.
        changed={**metadata,'universe_membership':{**metadata['universe_membership'],'provider_id':'replacement-identity'}}
        fresh=data.freeze('equities','NEW_B',[observed[-1]],changed)
        assert len(data.read(fresh))==1 and len(data.read(stock['id']))==12
        paper=Paper(store,data,None,None)
        with pytest.raises(ValueError,match='identity changed'):
            await paper.observe({'candidate':'identity','market':'equities','strategy':encode({'instrument':'NEW_B','provider_id':'asset-NEW_B'})})
        assert store.one('SELECT count(*) AS n FROM notifications')['n']==0
        await data.fetcher.close()
    asyncio.run(scenario())
