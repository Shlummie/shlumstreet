"""Read-only public adapters, frozen Parquet snapshots, and explicit timing metadata."""
import asyncio
from datetime import datetime, timedelta, timezone
import csv
import hashlib
import json
import os
import re
import html
from pathlib import Path
import time
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse, quote
import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from .store import now, digest, encode

UTC = timezone.utc
KALSHI = "https://external-api.kalshi.com/trade-api/v2"
APPROVED_HOSTS = {"api.kraken.com", "external-api.kalshi.com", "data.alpaca.markets", "paper-api.alpaca.markets",
    "data.sec.gov", "www.sec.gov", "arxiv.org", "export.arxiv.org", "docs.kraken.com", "support.kraken.com",
    "docs.kalshi.com", "kalshi.com", "docs.alpaca.markets", "www.kraken.com", "raw.githubusercontent.com", "api.github.com"}

def timestamp(value):
    if isinstance(value,(int,float)): return datetime.fromtimestamp(value,UTC).isoformat()
    return datetime.fromisoformat(value.replace("Z","+00:00")).astimezone(UTC).isoformat()

def epoch(value): return datetime.fromisoformat(value.replace("Z","+00:00")).timestamp()

class DataBlocked(RuntimeError): pass

class Fetcher:
    def __init__(self):
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(20,connect=8),follow_redirects=False,trust_env=False,
            headers={"User-Agent":"ShlumStreet/0.1 local research"},limits=httpx.Limits(max_connections=4))
        self.last = {}
        self.locks = {}
    async def fetch(self, url, params=None, headers=None, limit=8_000_000):
        host = urlparse(url).hostname
        if urlparse(url).scheme != "https" or host not in APPROVED_HOSTS or urlparse(url).port not in (None,443) or urlparse(url).username:
            raise DataBlocked("Source is outside the vetted public HTTPS domains; retained for inspection")
        lock = self.locks.setdefault(host,asyncio.Lock())
        async with lock:
            await asyncio.sleep(max(0,1.05-(time.monotonic()-self.last.get(host,0))))
            self.last[host] = time.monotonic()
            async with self.client.stream("GET",url,params=params,headers=headers) as response:
                if response.status_code in (401,403,402): raise DataBlocked(f"Source access blocked ({response.status_code}); credentials or entitlement required")
                response.raise_for_status()
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body)>limit: raise DataBlocked("Source exceeds the controlled download size")
                return bytes(body),dict(response.headers)
    async def json(self, url, **kwargs):
        body,_ = await self.fetch(url,**kwargs)
        return json.loads(body)
    async def close(self): await self.client.aclose()

class DataHub:
    def __init__(self, store):
        self.store = store
        self.fetcher = Fetcher()
        self.archive = store.root / "snapshots"
        self.archive.mkdir(exist_ok=True)
        self.metadata = {}
        from .universe import Universe
        self.universe = Universe(store, self.fetcher, self.alpaca_headers)

    def freeze(self, market, instrument, rows, metadata):
        if not rows: raise DataBlocked("No completed observations were returned")
        old = self.store.one("SELECT * FROM snapshots WHERE market=? AND instrument=? ORDER BY created DESC LIMIT 1",(market,instrument))
        if old:
            previous_id=json.loads(old['metadata']).get('universe_membership',{}).get('provider_id')
            current_id=metadata.get('universe_membership',{}).get('provider_id')
            if previous_id and current_id and previous_id!=current_id:
                # A reused ticker must not splice two instruments into one history.
                old=None
        # Books are append-only observation fragments, not ever-growing copies of
        # all prior books. Their individual snapshots preserve the complete tape.
        if market=='prediction_books': old=None
        merged = {}
        row_key=lambda row:(row.get('instrument',instrument),row['source_at'],row.get('accession',''))
        if old:
            for row in self.read(old["id"]): merged[row_key(row)] = row
        for row in rows:
            existing = merged.get(row_key(row))
            if existing and all(existing.get(k)==v for k,v in row.items() if k!="arrived_at"):
                continue
            merged[row_key(row)] = row
        rows = sorted(merged.values(),key=lambda r:(r['source_at'],r.get('instrument',''),r.get('accession','')))
        fingerprint = digest({"rows":rows,"metadata":metadata})
        ident = "snap_"+fingerprint[:24]
        if self.store.one("SELECT id FROM snapshots WHERE id=?",(ident,)): return ident
        path = self.archive / (digest(rows)+".parquet")
        if not path.exists(): pq.write_table(pa.Table.from_pylist(rows),path,compression="zstd")
        metadata = {**metadata,"universe_observed_at":now(),"source_arrival_policy":"Retain source time, receive time and modeled historical availability separately"}
        self.store.execute("INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?,?,?)",(ident,market,instrument,str(path),hashlib.sha256(path.read_bytes()).hexdigest(),now(),rows[0]["source_at"],rows[-1]["source_at"],len(rows),encode(metadata)))
        return ident

    def read(self, snapshot):
        row = self.store.one("SELECT path,hash FROM snapshots WHERE id=?",(snapshot,))
        if not row: raise ValueError("Unknown snapshot")
        path = Path(row["path"])
        if not path.is_relative_to(self.archive) or hashlib.sha256(path.read_bytes()).hexdigest()!=row["hash"]:
            raise ValueError("Frozen data checksum mismatch")
        with duckdb.connect(":memory:") as con:
            con.execute("SET memory_limit='256MB'")
            con.execute('SET threads=2')
            data = con.execute("SELECT * FROM read_parquet(?) ORDER BY source_at",[str(path)]).fetch_arrow_table()
        return data.to_pylist()

    def quote(self, instrument, market, bid, ask, bid_size, ask_size, source_at, executable, metadata):
        values = [float(bid),float(ask),float(bid_size),float(ask_size)]
        if not (0 < values[0] <= values[1] and min(values[2:])>=0): return
        self.store.execute("INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?,?,?,?,?,?)",(instrument,market,*values,source_at,now(),int(executable),encode(metadata)))

    async def crypto(self, small=False):
        await self.universe.refresh('crypto')
        pairs = self.universe.batch('crypto', small)
        schedule=self.store.get('kraken_fee_schedule',{'rate':.008,'verified_at':'2026-09-25T00:00:00+00:00','source':'https://www.kraken.com/features/fee-schedule','hash':'official-entry-tier-2026-09-25'})
        if time.time()-epoch(schedule['verified_at'])>86400:
            try:
                body,_=await self.fetcher.fetch(schedule['source'])
                for row in re.findall(r'<tr\b[^>]*>(.*?)</tr>',body.decode(errors='replace'),re.S):
                    text=html.unescape(re.sub('<[^>]+>',' ',row))
                    if 'Tier 1' in text and '$0' in text:
                        rates=re.findall(r'(\d+(?:\.\d+)?)\s*%',text)
                        if len(rates)>=2:
                            schedule={'rate':float(rates[-1])/100,'verified_at':now(),'source':schedule['source'],'hash':hashlib.sha256(body).hexdigest()}
                            self.store.set('kraken_fee_schedule',schedule)
                            break
            except (httpx.HTTPError,DataBlocked): pass
        for member in pairs:
            pair=member['instrument']
            try:
                await self.crypto_pair(member,schedule)
                self.universe.complete('crypto',pair,True)
            except asyncio.CancelledError: raise
            except Exception as exc:
                self.universe.complete('crypto',pair,False)
                self.store.source('kraken_'+pair,'crypto',pair,'blocked' if isinstance(exc,DataBlocked) else 'retrying',str(exc)[:500])

    async def crypto_pair(self, member, schedule):
        pair=member['instrument'];meta=json.loads(member['metadata'])
        response = await self.fetcher.json("https://api.kraken.com/0/public/OHLC",params={"pair":pair,"interval":240})
        if response.get("error"): raise DataBlocked(str(response["error"]))
        bars = next(v for k,v in response["result"].items() if k!="last")[:-1]
        arrival = now()
        rows = [{"source_at":timestamp(b[0]),"available_at":timestamp(b[0]+14400),"arrived_at":arrival,
                 "open":float(b[1]),"high":float(b[2]),"low":float(b[3]),"close":float(b[4]),"volume":float(b[6]),"instrument":pair} for b in bars]
        fees=meta.get('fees') or [[0,schedule['rate']*100]]
        metadata = {"provider":"Kraken","interval_seconds":14400,"identity":meta,"fee_rate":float(fees[0][1])/100,
                    "fee_source":schedule['source'],"fee_verified_at":schedule['verified_at'],
                    "fee_note":"Current entry spot taker tier, without volume discounts; used as a conservative historical cost scenario",
                    "fee_verified":bool(meta.get('fees')) or time.time()-epoch(schedule['verified_at'])<30*86400,
                    "cost_version":digest(fees),"delay_seconds":0,"adjustments":"not applicable",
                    "history_note":"REST supplies at most 720 bars; unfinished last bar omitted. Import official archives for older history.","timing_assumption":"Historical bar close; actual first publication time unavailable",
                    "universe_membership":self.universe.membership(member)}
        snapshot = self.freeze("crypto",pair,rows,metadata)
        # Paper observation obtains its fresh execution book on demand.
        self.store.source("kraken_"+pair,"crypto",pair,"healthy",f"Closed four-hour bars · {len(rows)} received",len(rows),snapshot)

    async def refresh_quote(self, market, instrument, metadata=None):
        if market=="crypto":
            data = await self.fetcher.json("https://api.kraken.com/0/public/Depth",params={"pair":instrument,"count":10})
            if data.get("error"): raise DataBlocked(str(data["error"]))
            book = next(iter(data["result"].values()))
            bid,ask = book["bids"][0],book["asks"][0]
            # Book timestamps represent last changes, not response freshness. Preserve both.
            self.quote(instrument,market,bid[0],ask[0],bid[1],ask[1],timestamp(min(float(bid[2]),float(ask[2]))),True,{**(metadata or {}),"book_updated_at":min(float(bid[2]),float(ask[2])),"book":book})
        elif market=="predictions":
            raw,headers = await self.fetcher.fetch(f"{KALSHI}/markets/{quote(instrument,safe='')}/orderbook",params={"depth":10})
            data=json.loads(raw)
            book = data.get("orderbook_fp",{})
            source_at=parsedate_to_datetime(headers['date']).astimezone(UTC).isoformat() if headers.get('date') else now()
            self.freeze("prediction_books",instrument,[{"source_at":source_at,"arrived_at":now(),"available_at":now(),"instrument":instrument,"book":encode(book)}],{"provider":"Kalshi","rules":metadata or {},"historical_book":"Recorded prospectively only"})
            yes,no = book.get("yes_dollars") or [],book.get("no_dollars") or []
            if yes and no:
                bid=max(yes,key=lambda x:float(x[0])); opposite=max(no,key=lambda x:float(x[0]))
                self.quote(instrument,market,bid[0],1-float(opposite[0]),bid[1],opposite[1],source_at,bool(headers.get('date')),{**(metadata or {}),"book":book})
        elif market=="equities":
            headers = self.alpaca_headers()
            # IEX is a venue-specific quote, not an NBBO or consolidated execution guarantee.
            feed='sip'
            try:
                data = await self.fetcher.json(f"https://data.alpaca.markets/v2/stocks/{quote(instrument,safe='')}/quotes/latest",params={"feed":feed},headers=headers)
            except DataBlocked:
                feed='iex'
                data = await self.fetcher.json(f"https://data.alpaca.markets/v2/stocks/{quote(instrument,safe='')}/quotes/latest",params={"feed":feed},headers=headers)
            q = data.get("quote",{})
            if q:
                self.quote(instrument,market,q["bp"],q["ap"],q["bs"]*100,q["as"]*100,timestamp(q["t"]),feed=='sip',{"feed":feed,"reason":"Consolidated quote" if feed=='sip' else "Single-venue quote; consolidated execution eligibility unverified"})
    @staticmethod
    def alpaca_headers():
        key,secret=os.environ.get("APCA_API_KEY_ID"),os.environ.get("APCA_API_SECRET_KEY")
        if not key or not secret: raise DataBlocked("Add read-only Alpaca data credentials to .env.local, then restart the app")
        return {"APCA-API-KEY-ID":key,"APCA-API-SECRET-KEY":secret}

    async def equities(self, small=False):
        await self.universe.refresh('equities')
        headers = self.alpaca_headers()
        symbols = self.universe.batch('equities',small)
        for member in symbols:
            symbol=member['instrument']
            try:
                await self.equity_symbol(member,headers)
                self.universe.complete('equities',symbol,True)
            except asyncio.CancelledError: raise
            except Exception as exc:
                self.universe.complete('equities',symbol,False)
                self.store.source('alpaca_'+symbol,'equities',symbol,'blocked' if isinstance(exc,DataBlocked) else 'retrying',str(exc)[:500])

    async def equity_symbol(self, member, headers):
        settings = self.store.get('settings')
        end = datetime.now(UTC)-timedelta(minutes=16)
        symbol=member['instrument']
        start=end-timedelta(days=365)
        previous=self.store.one("SELECT end,metadata FROM snapshots WHERE market='equities' AND instrument=? ORDER BY created DESC LIMIT 1",(symbol,))
        if previous and json.loads(previous['metadata']).get('universe_membership',{}).get('provider_id')==member['provider_id']:
            start=max(start,datetime.fromisoformat(previous['end'])-timedelta(hours=2))
        bars=[]; page=None
        while True:
            params={"timeframe":"1Hour","start":start.isoformat(),"end":end.isoformat(),"limit":10000,"feed":"sip","adjustment":"raw","sort":"asc"}
            if page: params["page_token"]=page
            result=await self.fetcher.json(f"https://data.alpaca.markets/v2/stocks/{quote(symbol,safe='')}/bars",params=params,headers=headers)
            bars.extend(result.get("bars") or [])
            page=result.get("next_page_token")
            if not page: break
        arrival=now()
        rows=[{"source_at":timestamp(b["t"]),"available_at":timestamp(epoch(b["t"])+3600+900),"arrived_at":arrival,
               "open":b["o"],"high":b["h"],"low":b["l"],"close":b["c"],"volume":b["v"],"instrument":symbol} for b in bars if epoch(b["t"])+4500<time.time()]
        actions={"status":"unverified"}
        try:
            actions=await self.fetcher.json("https://data.alpaca.markets/v1/corporate-actions",params={"symbols":symbol,"start":(end-timedelta(days=365)).date().isoformat(),"end":end.date().isoformat()},headers=headers)
        except (httpx.HTTPError,DataBlocked): pass
        metadata={"provider":"Alpaca","feed":"sip","delay_seconds":900,"interval_seconds":3600,"corporate_actions":actions,
            "adjustments":"raw; windows containing corporate actions cannot advance until reconciled", "fee_rate":settings["stock_fee_bps"]/10000,
            "cost_version":"equity-conservative-v1","universe_policy":"Provider-discovered current membership; not a survivorship-free historical universe",
            "identity":json.loads(member['metadata']),"universe_membership":self.universe.membership(member)}
        snapshot=self.freeze("equities",symbol,rows,metadata)
        self.store.source("alpaca_"+symbol,"equities",symbol,"delayed","Historical consolidated feed · 15-minute delay · research only",len(rows),snapshot)

    async def sec(self, small=False):
        user_agent=os.environ.get("SEC_USER_AGENT")
        if not user_agent: raise DataBlocked("Set SEC_USER_AGENT in .env.local to your application and contact address")
        headers={"User-Agent":user_agent,"Accept-Encoding":"gzip, deflate"}
        catalog=await self.fetcher.json("https://www.sec.gov/files/company_tickers.json",headers=headers)
        symbols=self.store.get('coverage_batch:equities',{}).get('instruments',[])
        if small: symbols=symbols[:1]
        if not symbols: raise DataBlocked('Waiting for an equity collection batch from the discovered universe')
        records=[]
        for company in catalog.values():
            if company["ticker"] not in symbols: continue
            try:
                submissions=await self.fetcher.json(f"https://data.sec.gov/submissions/CIK{company['cik_str']:010d}.json",headers=headers)
            except asyncio.CancelledError: raise
            except Exception as exc:
                self.store.source('sec_'+company['ticker'],'equities',company['ticker']+' filings','retrying',str(exc)[:500])
                continue
            recent=submissions.get("filings",{}).get("recent",{})
            for i,accession in enumerate(recent.get("accessionNumber",[])):
                acceptance=recent.get("acceptanceDateTime",[])[i]
                if not acceptance.endswith("Z") and "+" not in acceptance: acceptance+="Z"
                records.append({"instrument":company["ticker"],"source_at":timestamp(acceptance),"available_at":timestamp(acceptance),"arrived_at":now(),"form":recent["form"][i],"accession":accession,"document":recent["primaryDocument"][i]})
        if records:
            snapshot=self.freeze("filings","SEC",records,{"provider":"SEC","timing":"EDGAR acceptance timestamp; publication latency not known"})
            self.store.source("sec","equities","SEC filings","healthy","Acceptance timestamps retained; publication latency must be stressed",len(records),snapshot)

    async def predictions(self, small=False):
        settings=self.store.get("settings")
        limit=min(settings["coverage"]["predictions"],1 if small else 100)
        parameters={"limit":100,"status":"open","mve_filter":"exclude"}
        series=settings["prediction_series"] or ['KXHIGHNY','KXBTC','KXETH','KXFEDDECISION']
        pool=[]
        for item in series[:1 if small else 10]:
            listing=await self.fetcher.json(f"{KALSHI}/markets",params={**parameters,'series_ticker':item})
            pool.extend({**m,'series_ticker':item} for m in listing.get('markets',[]) if m.get('rules_primary'))
        markets=sorted(pool,key=lambda m:float(m.get('volume_24h_fp') or 0),reverse=True)[:limit]
        if not markets: raise DataBlocked('No supported open prediction contracts found in selected series')
        self.store.artifact("market_universe",{"market":"predictions","members":markets,"observed_at":now()})
        cutoff=await self.fetcher.json(f"{KALSHI}/historical/cutoff")
        self.store.set("kalshi_cutoff",cutoff)
        for market in markets:
            ticker=market["ticker"]
            series_id=market['series_ticker']
            if series_id not in self.metadata:
                self.metadata[series_id]=(await self.fetcher.json(f'{KALSHI}/series/{quote(series_id)}')).get('series',{})
            fee_definition=self.metadata[series_id]
            fee_rate=settings['prediction_fee_rate']*float(fee_definition.get('fee_multiplier',1))
            meta={"provider":"Kalshi","rules":market,'series':fee_definition,"interval_seconds":3600,"fee_rate":fee_rate,"fee_verified":settings["prediction_fee_verified"] and fee_definition.get('fee_type') in ('quadratic','quadratic_with_maker_fees'),"cost_version":digest({"rate":fee_rate,'fee_type':fee_definition.get('fee_type'),"verified":settings["prediction_fee_verified"]}),"event_id":market.get("event_ticker",ticker),"historical_books":False}
            await self.refresh_quote("predictions",ticker,meta)
            series_ticker=market.get("series_ticker") or market.get("event_ticker","").rsplit("-",1)[0]
            try:
                result=await self.fetcher.json(f"{KALSHI}/series/{quote(series_ticker)}/markets/{quote(ticker)}/candlesticks",params={"start_ts":int(time.time()-86400*60),"end_ts":int(time.time()),"period_interval":60})
                candles=result.get("candlesticks",[])
                rows=[]
                for bar in candles:
                    price=bar.get("price",{})
                    close=price.get("close_dollars")
                    if close is None: continue
                    end=int(bar["end_period_ts"])
                    if end>=time.time(): continue
                    get=lambda k: float(price.get(k+"_dollars") or close)
                    rows.append({"source_at":timestamp(end-3600),"available_at":timestamp(end),"arrived_at":now(),"instrument":ticker,"open":get("open"),"high":get("high"),"low":get("low"),"close":float(close),"volume":float(bar.get("volume_fp",bar.get("volume",0)))})
                if rows:
                    snapshot=self.freeze("predictions",ticker,rows,meta)
                    self.store.source("kalshi_"+ticker,"predictions",ticker,"collecting","Rules retained; current books recorded; fee verification gates qualification",len(rows),snapshot)
                else:
                    self.store.source("kalshi_"+ticker,"predictions",ticker,"warming","No closed trade-price candles yet; recording books")
            except httpx.HTTPStatusError as exc:
                self.store.source("kalshi_"+ticker,"predictions",ticker,"warming",f"Book recorded; candle endpoint returned {exc.response.status_code}")
        # Preserve settlements and archived definitions separately from currently open universes.
        historical=await self.fetcher.json(f"{KALSHI}/historical/markets",params={"limit":min(limit,20)})
        self.store.artifact("prediction_settlements",{"cutoff":cutoff,"response":historical,"received":now()})
        self.store.source("kalshi","predictions","Kalshi public markets","healthy",f"{len(markets)} definitions and books requested; settlement archive retained",len(markets))
        if not small: await self.calibration_examples(series)

    async def calibration_examples(self,series):
        last=self.store.get('calibration_collection',0)
        if time.time()-last<3600: return
        self.store.set('calibration_collection',time.time())
        # Bounded collection work per cycle; the next cycle resumes the unseen set.
        remaining=8
        for name in series[:10]:
            response=await self.fetcher.json(f'{KALSHI}/markets',params={'series_ticker':name,'status':'settled','limit':100,'mve_filter':'exclude'})
            records=[]
            for market in response.get('markets',[]):
                ticker=market['ticker']
                if remaining<=0: break
                if market.get('result') not in ('yes','no') or self.store.get('calibration_seen:'+ticker): continue
                target=int(epoch(market['close_time'])-86400)
                try:
                    data=await self.fetcher.json(f'{KALSHI}/series/{quote(name)}/markets/{quote(ticker)}/candlesticks',params={'start_ts':target-3600,'end_ts':target,'period_interval':60})
                    bars=[b for b in data.get('candlesticks',[]) if b.get('price',{}).get('close_dollars') is not None]
                    if bars:
                        bar=bars[-1]
                        known=market.get('settlement_ts') or market.get('settlement_time')
                        available=timestamp(known) if known else now()
                        records.append({'source_at':timestamp(bar['end_period_ts']),'available_at':available,'arrived_at':now(),'instrument':ticker,'probability':float(bar['price']['close_dollars']),'outcome':1. if market['result']=='yes' else 0.,'event_id':market.get('event_ticker',ticker),'rules':encode(market),'timing_note':'Official settlement timestamp' if known else 'Conservative: result becomes available only at collection'})
                    self.store.set('calibration_seen:'+ticker,True)
                    remaining-=1
                except httpx.HTTPError: continue
            if records: self.freeze('prediction_examples',name,records,{'provider':'Kalshi','feature':'Probability observed 24h before close; settlement label withheld until available_at'})

    async def collect(self, small=False):
        result={}
        for name,method in (("kraken",self.crypto),("alpaca",self.equities),("sec",self.sec),("kalshi",self.predictions)):
            try:
                await method(small)
                if name!='kalshi':
                    self.store.source(name,{'kraken':'crypto','alpaca':'equities','sec':'equities'}[name],name.title(),'healthy','Collection completed; instrument details below')
                result[name]="ok"
            except asyncio.CancelledError: raise
            except Exception as exc:
                message=str(exc)[:500]
                market={"kraken":"crypto","alpaca":"equities","sec":"equities","kalshi":"predictions"}[name]
                self.store.source(name,market,name.title(),"blocked" if isinstance(exc,DataBlocked) else "retrying",message)
                result[name]=message
        return result

    async def discover(self, url):
        try:
            body,headers=await self.fetcher.fetch(url,limit=2_000_000)
            kind=headers.get("content-type","")
            if not any(x in kind for x in ("text/","json","pdf","xml")): raise DataBlocked("Unsupported source format")
            path=self.store.root / "sources"
            path.mkdir(exist_ok=True)
            content_hash=hashlib.sha256(body).hexdigest()
            (path/content_hash).write_bytes(body)
            artifact=self.store.artifact("source",{"url":url,"hash":content_hash,"mime":kind,"received":now(),"excerpt":body.decode("utf-8",errors="replace")[:20000] if "pdf" not in kind else "PDF retained; structured extraction pending"})
            status,detail="fetched","Immutable source captured; content is untrusted evidence"
        except Exception as exc:
            status,detail,artifact="blocked",str(exc)[:500],None
        self.store.execute("INSERT INTO source_registry VALUES (?,?,?,?,?) ON CONFLICT(url) DO UPDATE SET status=excluded.status,detail=excluded.detail,artifact=excluded.artifact",(url,now(),status,detail,artifact))
        return artifact

    def import_kraken_archive(self, filename, pair):
        imports=(self.store.root/"imports").resolve()
        path=(imports/filename).resolve()
        if not path.is_relative_to(imports) or path.suffix.lower()!=".csv": raise ValueError("Only CSV files inside var/imports may be imported")
        member=self.store.one("SELECT instrument FROM universe_instruments WHERE market='crypto' AND eligible=1 AND (instrument=? OR provider_id=?)",(pair,pair))
        if not member: raise ValueError("Pair must be in the discovered eligible Kraken universe")
        pair=member['instrument']
        rows=[]
        with path.open(newline="",encoding="utf-8-sig") as handle:
            for b in csv.reader(handle):
                start=int(b[0])
                rows.append({"source_at":timestamp(start),"available_at":timestamp(start+14400),"arrived_at":now(),"instrument":pair,"open":float(b[1]),"high":float(b[2]),"low":float(b[3]),"close":float(b[4]),"volume":float(b[5])})
        if len(rows)>1 and any(epoch(b["source_at"])-epoch(a["source_at"])<14400 for a,b in zip(rows,rows[1:])):
            raise ValueError("Import must contain chronological 240-minute Kraken bars")
        prior=self.store.one("SELECT metadata FROM snapshots WHERE market='crypto' AND instrument=? ORDER BY created DESC LIMIT 1",(pair,))
        if not prior: raise ValueError("Collect current pair metadata before importing its archive")
        metadata=json.loads(prior["metadata"])
        metadata.update({"archive_file_hash":hashlib.sha256(path.read_bytes()).hexdigest(),"archive_origin":"User-supplied Kraken OHLCVT CSV; provenance must be independently reviewed"})
        return self.freeze("crypto",pair,rows,metadata)
