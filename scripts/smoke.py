"""One bounded real-source/Codex/worker smoke, with explicit blocked-source evidence."""
import argparse
import asyncio
from datetime import datetime,timezone
import json
from pathlib import Path
from dotenv import load_dotenv
from shlumstreet.config import ROOT
from shlumstreet.store import Store,encode,now
from shlumstreet.codex import Codex
from shlumstreet.data import DataHub
from shlumstreet.sandbox import Sandbox
from shlumstreet.research import object_schema

async def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--data-only',action='store_true')
    args=parser.parse_args()
    load_dotenv(ROOT/'.env.local')
    store=Store(ROOT/'var'/'verification')
    codex=Codex(store);data=DataHub(store);sandbox=Sandbox(store)
    report={'started':now()}
    try:
        setup=await codex.setup() if not args.data_only else {'ready':False,'account':None,'models':[],'error':None}
        report['codex_setup']={'ready':setup['ready'],'account':setup['account'],'models':[m['model'] for m in setup['models']],'error':setup['error']}
        report['sources']=await data.collect(small=True)
        report['snapshots']=store.rows('SELECT market,instrument,rows,start,end FROM snapshots ORDER BY created')
        report['docker']=await sandbox.setup()
        if report['docker']['ready']:
            async with sandbox.worker("def on_bar(history, state, parameters):\n    return 0.0\n") as worker:
                report['worker_target']=await worker.observe([{'close':100.,'source_at':now(),'available_at':now()}],{},now())
        if setup['ready']:
            choice=codex.resolve('source')
            supported=next(m for m in codex.catalog if m['model']==choice['model']).get('supportedReasoningEfforts',[])
            if supported: choice['effort']=supported[0]['reasoningEffort']
            result=await codex.run('source','This is one bounded connection smoke, not alpha research. Return {"ok": true, "note": "Structured research connection verified"}. Do not use tools.',object_schema({'ok':{'type':'boolean'},'note':{'type':'string'}}),choice)
            report['codex_job']=result
    except Exception as exc:
        report['failure']=f'{type(exc).__name__}: {exc}'
    finally:
        await codex.close();await data.fetcher.close();await sandbox.stop()
    report['finished']=now()
    path=ROOT/'var'/'verification'/('data-smoke-report.json' if args.data_only else 'smoke-report.json')
    path.write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(report,indent=2))

if __name__=='__main__': asyncio.run(main())
