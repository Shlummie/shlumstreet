"""Provider-discovered instruments and durable, bounded collection rotation."""
from datetime import datetime, timedelta, timezone
import json
import re
from .data import DataBlocked, epoch
from .store import digest, encode, now

CATALOG_URLS = {'equities': 'https://paper-api.alpaca.markets/v2/assets',
                'crypto': 'https://api.kraken.com/0/public/AssetPairs'}
# Fiat bases are outside the spot-crypto research mandate. Stablecoins remain in it.
FIAT = {'USD','EUR','GBP','JPY','CAD','AUD','CHF','CNH','CNY','AED','BRL','TRY','PLN','ARS','MXN','NZD','RUB'}


def normalize_catalog(market, raw):
    rows = {}
    if market == 'crypto':
        if not isinstance(raw, dict) or raw.get('error') or not isinstance(raw.get('result'), dict):
            raise DataBlocked('Kraken asset catalog is unavailable or malformed')
        items = raw['result'].items()
    else:
        if not isinstance(raw, list): raise DataBlocked('Alpaca asset catalog is not an asset list')
        items = ((item.get('id'), item) for item in raw if isinstance(item, dict))
    for provider_id, item in items:
        if not isinstance(item, dict): continue
        symbol = item.get('altname') if market == 'crypto' else item.get('symbol')
        if not provider_id or not isinstance(symbol, str) or not re.fullmatch(r'[A-Za-z0-9._/-]{1,120}', symbol): continue
        if market == 'crypto':
            base = item.get('base', '')
            fiat = base in FIAT or base.startswith('Z') and base[1:] in FIAT
            eligible = (item.get('aclass_base') == 'currency' and item.get('quote') in ('USD', 'ZUSD')
                        and item.get('status') == 'online' and not fiat and not symbol.endswith('.d'))
            label = item.get('wsname', symbol)
        else:
            eligible = item.get('class', item.get('asset_class')) == 'us_equity' and item.get('status') == 'active' and item.get('tradable') is True
            label = item.get('name', symbol)
        row = {'instrument': symbol, 'provider_id': str(provider_id), 'name': label,
               'status': item.get('status', 'unknown'), 'eligible': bool(eligible), 'metadata': item}
        # Prefer an active identity if a provider includes historical aliases.
        if symbol not in rows or (row['eligible'], row['provider_id']) > (rows[symbol]['eligible'], rows[symbol]['provider_id']): rows[symbol] = row
    if not rows: raise DataBlocked('Asset catalog returned no identifiable instruments; previous membership retained')
    return sorted(rows.values(), key=lambda value: value['instrument'])


class Universe:
    def __init__(self, store, fetcher, alpaca_headers):
        self.store, self.fetcher, self.alpaca_headers = store, fetcher, alpaca_headers

    async def refresh(self, market, force=False):
        state = self.store.get('universe:'+market, {})
        stamp = now()
        if not force and state.get('retry_at', '') > stamp:
            if state.get('artifact'): return
            raise DataBlocked(state.get('error', 'Catalog retry pending'))
        if not force and state.get('refreshed') and epoch(stamp)-epoch(state['refreshed']) < 86400: return
        params = {'status': 'active', 'asset_class': 'us_equity'} if market == 'equities' else {'aclass_base': 'currency'}
        try:
            headers = self.alpaca_headers() if market == 'equities' else None
            raw = await self.fetcher.json(CATALOG_URLS[market], params=params, headers=headers, limit=32_000_000)
            records = normalize_catalog(market, raw)
        except Exception as exc:
            state.update(status='blocked', error=str(exc)[:500], retry_at=(datetime.now(timezone.utc)+timedelta(minutes=15)).isoformat())
            self.store.set('universe:'+market, state)
            self.store.source('universe_'+market, market, 'Instrument universe', 'blocked', state['error'])
            if state.get('artifact'): return
            raise
        artifact = self.store.artifact('universe_catalog', {'market': market, 'url': CATALOG_URLS[market], 'parameters': params,
            'observed_at': stamp, 'records': records, 'scope': 'Provider-listed instruments; current membership is not a historical survivorship-free universe'})
        with self.store.transaction() as con:
            con.execute("UPDATE universe_instruments SET eligible=0,status='absent_from_catalog',catalog_artifact=? WHERE market=?", (artifact, market))
            for row in records:
                con.execute("""INSERT INTO universe_instruments(market,instrument,provider_id,name,status,eligible,metadata,first_seen,last_seen,catalog_artifact)
                    VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(market,instrument) DO UPDATE SET
                    provider_id=excluded.provider_id,name=excluded.name,status=excluded.status,eligible=excluded.eligible,
                    metadata=excluded.metadata,last_seen=excluded.last_seen,catalog_artifact=excluded.catalog_artifact,
                    first_seen=CASE WHEN provider_id=excluded.provider_id THEN first_seen ELSE excluded.first_seen END,
                    last_attempt=CASE WHEN provider_id=excluded.provider_id THEN last_attempt ELSE NULL END,
                    last_collected=CASE WHEN provider_id=excluded.provider_id THEN last_collected ELSE NULL END,
                    failures=CASE WHEN provider_id=excluded.provider_id THEN failures ELSE 0 END,
                    retry_at=CASE WHEN provider_id=excluded.provider_id THEN retry_at ELSE NULL END""",
                    (market,row['instrument'],row['provider_id'],row['name'],row['status'],int(row['eligible']),encode(row['metadata']),stamp,stamp,artifact))
            con.execute('INSERT OR REPLACE INTO kv VALUES (?,?)', ('universe:'+market, encode({'status':'ready','refreshed':stamp,'artifact':artifact,'error':None})))
        self.store.source('universe_'+market,market,'Instrument universe','healthy',f"{sum(row['eligible'] for row in records)} eligible instruments discovered; rotating collection",len(records))

    def members(self, market, details=True):
        fields='*' if details else 'instrument,provider_id,last_collected'
        records = self.store.rows(f'SELECT {fields} FROM universe_instruments WHERE market=? AND eligible=1 ORDER BY coalesce(last_attempt,\'\'),instrument', (market,))
        settings = self.store.get('settings')
        if settings.get('universe_mode',{}).get(market,'all') == 'manual':
            requested = {symbol.strip().upper() for symbol in settings[market]}
            records = [row for row in records if row['instrument'].upper() in requested or row['provider_id'].upper() in requested]
        return records

    def paper_instruments(self, market):
        rows = self.store.rows("""SELECT instrument FROM positions WHERE market=? UNION
            SELECT json_extract(c.strategy,'$.instrument') AS instrument FROM paper_strategies p
            JOIN candidates c ON c.id=p.candidate WHERE c.market=? AND p.status!='retired'""", (market,market))
        return {row['instrument'] for row in rows if row['instrument']}

    def batch(self, market, small=False):
        settings = self.store.get('settings')
        limit = 1 if small else settings['coverage'][market]
        members = self.members(market)
        paper = self.paper_instruments(market)
        # Paper observations stay eligible for maintenance after switching a manual list.
        all_rows = self.store.rows('SELECT * FROM universe_instruments WHERE market=? AND eligible=1 ORDER BY coalesce(last_attempt,\'\'),instrument', (market,))
        eligible = {row['instrument']:row for row in [*members, *(row for row in all_rows if row['instrument'] in paper)]}
        scope = digest({'mode':settings.get('universe_mode',{}).get(market,'all'), 'manual':settings[market] if settings.get('universe_mode',{}).get(market)=='manual' else [], 'limit':limit})
        key = 'coverage_batch:'+market
        with self.store.transaction() as con:
            saved = con.execute('SELECT value FROM kv WHERE key=?',(key,)).fetchone()
            saved = json.loads(saved[0]) if saved else {}
            pending = [symbol for symbol in saved.get('remaining',[]) if symbol in eligible] if saved.get('scope')==scope else []
            if not pending:
                stamp = now()
                ready = [row for row in eligible.values() if not row['retry_at'] or row['retry_at']<=stamp]
                ready.sort(key=lambda row:(row['last_attempt'] or '',row['instrument']))
                protected = [row for row in ready if row['instrument'] in paper]
                rotating = [row for row in ready if row['instrument'] not in paper]
                # Half the slots favor paper maintenance; the rest ensure exploration
                # progresses even when the observation queue is larger than coverage.
                take = min(len(protected), max(1, limit//2)) if not small else 0
                if limit==1 and protected and rotating:
                    take = int(saved.get('round',0)) % 2
                chosen = protected[:take]
                chosen += rotating[:limit-len(chosen)]
                chosen += protected[take:take+limit-len(chosen)]
                pending = [row['instrument'] for row in chosen]
                saved = {'scope':scope,'instruments':pending,'remaining':pending,'created':stamp,'round':saved.get('round',0)+1}
            else:
                saved['remaining'] = pending
            con.execute('INSERT OR REPLACE INTO kv VALUES (?,?)',(key,encode(saved)))
        return [eligible[symbol] for symbol in pending]

    def complete(self, market, instrument, success):
        with self.store.transaction() as con:
            row = con.execute('SELECT failures FROM universe_instruments WHERE market=? AND instrument=?',(market,instrument)).fetchone()
            if not row: return
            failures = 0 if success else row[0]+1
            retry = None if success else (datetime.now(timezone.utc)+timedelta(seconds=min(3600,60*2**min(failures-1,6)))).isoformat()
            stamp = now()
            con.execute('UPDATE universe_instruments SET last_attempt=?,last_collected=CASE WHEN ? THEN ? ELSE last_collected END,failures=?,retry_at=? WHERE market=? AND instrument=?',(stamp,success,stamp,failures,retry,market,instrument))
            key = 'coverage_batch:'+market
            row = con.execute('SELECT value FROM kv WHERE key=?',(key,)).fetchone()
            if row:
                batch = json.loads(row[0]);batch['remaining']=[value for value in batch['remaining'] if value!=instrument]
                con.execute('UPDATE kv SET value=? WHERE key=?',(encode(batch),key))

    @staticmethod
    def membership(row):
        return {key:row[key] for key in ('provider_id','first_seen','last_seen','catalog_artifact','status')}

    def summary(self):
        result = {}
        for market in ('equities','crypto'):
            rows = self.members(market,details=False)
            all_count = self.store.one('SELECT count(*) AS n FROM universe_instruments WHERE market=?',(market,))['n']
            batch = self.store.get('coverage_batch:'+market,{})
            result[market] = {**self.store.get('universe:'+market,{'status':'not_collected'}),
                'mode':self.store.get('settings').get('universe_mode',{}).get(market,'all'),
                'known':all_count,'eligible':len(rows),'collected':sum(bool(row['last_collected']) for row in rows),
                'batch_limit':self.store.get('settings')['coverage'][market],'batch':batch.get('instruments',[]),
                'pending':len(batch.get('remaining',[])),'paper_instruments':len(self.paper_instruments(market))}
        return result
