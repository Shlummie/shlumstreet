"""One deterministic registered evaluation on the captured real crypto sample."""
import asyncio
import json
from shlumstreet.config import ROOT
from shlumstreet.store import Store,uid,now
from shlumstreet.data import DataHub
from shlumstreet.sandbox import Sandbox
from shlumstreet.research import Research

async def main():
    store=Store(ROOT/'var/verification');data=DataHub(store);research=Research(store,data,Sandbox(store))
    try:
        snapshot=store.one("SELECT * FROM snapshots WHERE market='crypto' ORDER BY created DESC LIMIT 1")
        family=store.one("SELECT * FROM families WHERE id='crypto_momentum'")
        campaign=research.campaign(snapshot,family)
        batch=uid('smoke_batch_')
        store.execute('INSERT INTO batches(id,campaign,family,created,allocation_kind) VALUES (?,?,?,?,?)',(batch,campaign['id'],family['id'],now(),'build_smoke'))
        payload={'batch':batch,'campaign':campaign,'family':family,'snapshot':snapshot['id'],'instrument':snapshot['instrument']}
        ident=research.register(payload,{'name':'Bounded real-data smoke','rationale':'Build verification only','lookback':6,'threshold':.01,'hold_bars':6,'code':''})
        candidate=store.one('SELECT * FROM candidates WHERE id=?',(ident,))
        _,first=await research.run_eval(candidate,0)
        _,second=await research.run_eval(candidate,0,rerun=True)
        result={'candidate':ident,'snapshot':snapshot['id'],'metrics':first['metrics'],'identical_rerun':first['metrics']==second['metrics'],'holdout_consumed':bool(store.one('SELECT consumed_at FROM campaigns WHERE id=?',(campaign['id'],))['consumed_at']),'purpose':'Build smoke, not alpha evidence'}
        (ROOT/'var/verification/evaluation-smoke.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
        print(json.dumps(result,indent=2))
    finally: await data.fetcher.close()

if __name__=='__main__': asyncio.run(main())
