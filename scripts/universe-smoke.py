"""One public Kraken catalog and one rotating OHLC sample; no AI or live orders."""
import asyncio
import json
from shlumstreet.config import ROOT
from shlumstreet.data import DataHub
from shlumstreet.store import Store, now


async def main():
    store = Store(ROOT / 'var' / 'verification' / 'universe')
    data = DataHub(store)
    report = {'started': now()}
    try:
        await data.universe.refresh('crypto', force=True)
        await data.crypto(small=True)
        report['universe'] = data.universe.summary()['crypto']
        report['sample'] = store.one("SELECT instrument,rows,start,end,metadata FROM snapshots WHERE market='crypto' ORDER BY created DESC LIMIT 1")
        if not report['sample']:
            raise RuntimeError('No sample collected: '+str(store.rows('SELECT label,status,detail FROM sources ORDER BY updated DESC LIMIT 3')))
        metadata = json.loads(report['sample'].pop('metadata'))
        report['membership'] = metadata['universe_membership']
        report['outside_saved_seed_list'] = report['sample']['instrument'] not in store.get('settings')['crypto']
        report['additional_inference_tokens'] = 0
        report['notifications'] = store.one('SELECT count(*) AS n FROM notifications')['n']
        report['passed'] = True
    except Exception as exc:
        report.update(passed=False, failure=f'{type(exc).__name__}: {exc}')
        raise
    finally:
        await data.fetcher.close()
        report['finished'] = now()
        (store.root / 'smoke-report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    asyncio.run(main())
