from contextlib import asynccontextmanager
from copy import deepcopy
import asyncio
import json
import os
from pathlib import Path
import secrets
from fastapi import FastAPI,HTTPException,Request
from fastapi.responses import FileResponse,JSONResponse
from fastapi.staticfiles import StaticFiles
from dotenv import load_dotenv
from .config import ROOT,DATA,STAGES,DEFAULTS,EXPLORATION_SLOTS
from .store import Store,now,encode
from .runtime import Runtime

load_dotenv(ROOT/".env.local",override=False)
store=Store(DATA)
runtime=Runtime(store)

@asynccontextmanager
async def lifespan(app):
    store.recover()
    runtime.setup_task=asyncio.create_task(runtime.setup())
    yield
    if runtime.setup_task and not runtime.setup_task.done(): runtime.setup_task.cancel()
    await runtime.close()

app=FastAPI(title="ShlumStreet",version="0.1.0",lifespan=lifespan,docs_url="/api/docs")
token=secrets.token_urlsafe(32)

@app.middleware("http")
async def local_only(request:Request,call_next):
    host=request.headers.get("host","").split(":")[0]
    if host not in ("127.0.0.1","localhost","testserver"): return JSONResponse({"error":"Loopback host required"},status_code=403)
    if request.method not in ("GET","HEAD","OPTIONS"):
        origin=request.headers.get("origin")
        if origin and origin not in ("http://127.0.0.1:8765","http://localhost:8765","http://127.0.0.1:5173","http://localhost:5173"):
            return JSONResponse({"error":"Cross-origin requests are disabled"},status_code=403)
        if request.headers.get("x-shlum-token")!=token: return JSONResponse({"error":"Local session token required"},status_code=403)
    response=await call_next(request)
    response.headers["Cache-Control"]="no-store" if request.url.path.startswith("/api") else "no-cache"
    response.headers["X-Content-Type-Options"]="nosniff"
    response.headers["Referrer-Policy"]="no-referrer"
    response.headers["Content-Security-Policy"]="default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"
    return response

@app.get("/api/status")
def status():
    return {"token":token,"session":store.get("session"),"setup":runtime.setup_state,"heartbeat":store.get("heartbeat"),"checkpoint":store.get("checkpoint"),"counts":store.rows("SELECT state,count(*) AS n FROM candidates GROUP BY state"),"active_jobs":store.rows("SELECT id,stage,status,model,effort,error,updated FROM jobs WHERE status IN ('running','ready','waiting','retry') ORDER BY created LIMIT 30"),"events":store.rows("SELECT * FROM events ORDER BY id DESC LIMIT 25"),"allocation_count":store.get("allocation_count",0),"families":store.rows("SELECT * FROM families")}

@app.post("/api/lifecycle/{action}")
async def lifecycle(action:str):
    try:
        if action=="start": return await runtime.start()
        if action=="resume": return await runtime.start(resume=True)
        if action=="stop": return await runtime.stop()
        raise HTTPException(404,"Unknown lifecycle action")
    except HTTPException: raise
    except Exception as exc: raise HTTPException(409,str(exc))

@app.post("/api/setup")
async def setup(): return await runtime.setup()

@app.post('/api/shutdown')
async def shutdown():
    await runtime.stop('paused','Application closed; Resume restores the checkpoint')
    await runtime.close()
    return {'closed':True}

@app.get("/api/models")
def models(): return {"models":runtime.codex.catalog,"account":runtime.codex.account,"error":runtime.codex.error,"runtime":runtime.codex.runtime_info}

@app.get("/api/settings")
def settings(): return store.get("settings")

@app.put("/api/settings")
async def save_settings(request:Request):
    body=await request.json()
    value=deepcopy(store.get("settings"))
    if set(body)-set(DEFAULTS): raise HTTPException(400,"Unknown settings field")
    value.update(body)
    try:
        assert 1<=value["concurrency"]<=8 and isinstance(value["concurrency"],int)
        assert value['exploration_level'] in EXPLORATION_SLOTS and isinstance(value['independent_proposals'],bool)
        assert set(value['universe_mode'])=={'equities','crypto'} and all(mode in ('all','manual') for mode in value['universe_mode'].values())
        assert 1000<=value["capital"]<=10000 and 0<value["max_position_fraction"]<=.1
        assert 1<=value["worker_cpus"]<=4 and 128<=value["worker_memory_mb"]<=4096
        assert 30<=value["worker_idle_seconds"]<=900 and 10<=value["collector_interval_seconds"]<=3600
        assert 5<=value["research_interval_seconds"]<=300 and 1<=value["max_quote_age_seconds"]<=60
        assert 0<=value["recurring_cost_usd"]<=value["monthly_cost_ceiling"]<=50
        assert value["min_net_edge_usd"]>=0 and 0<=value["prediction_fee_rate"]<=1
        assert 0<=value["stock_fee_bps"]<=100 and 0<=value["stock_spread_bps"]<=1000 and 0<=value["crypto_slippage_bps"]<=1000
        for market,limit in (("equities",100), ("crypto",20),("predictions",100)):
            assert 1<=value["coverage"][market]<=limit
            assert isinstance(value["venue_eligible"][market],bool)
        for key in ("equities","crypto","prediction_series"):
            assert isinstance(value[key],list) and len(value[key])<=(100 if key=='prediction_series' else 50000) and all(isinstance(x,str) and 0<len(x)<=120 for x in value[key])
        assert set(value["models"])==set(STAGES)
        for stage in [*STAGES,"project_default"]:
            choice=value["project_default"] if stage=="project_default" else value["models"][stage]
            assert set(choice)=={"model","effort"}
            assert choice["model"] is None or isinstance(choice["model"],str)
            assert choice["effort"] is None or isinstance(choice["effort"],str)
    except (AssertionError,TypeError,KeyError): raise HTTPException(400,"Invalid settings; preserve supported ranges and complete model selections")
    old=store.get("settings")
    if any(value[k]!=old[k] for k in ("capital","max_position_fraction")):
        if store.one("SELECT count(*) AS n FROM candidates")["n"]: raise HTTPException(409,"Capital and risk are frozen after the first registered trial; create a separate data workspace for a different account")
        with store.transaction() as con:
            con.execute("UPDATE balances SET cash=?,initial=?",(value["capital"]/3,value["capital"]/3))
    store.set("settings",value)
    store.artifact("settings_revision",value)
    # Running jobs hold resolved model/effort snapshots. Waiting jobs are reconsidered.
    changed_stages=[stage for stage in STAGES if value['models'][stage]!=old['models'][stage] or value['project_default']!=old['project_default']]
    runtime.reconsider_waiting(changed_stages)
    return value

@app.get("/api/usage")
def usage(): return runtime.usage()

@app.get("/api/experiments")
def experiments():
    return {"candidates":store.rows("SELECT c.*,e.metrics FROM candidates c LEFT JOIN evaluations e ON c.evaluation=e.id ORDER BY c.created DESC LIMIT 200"),"proposals":store.rows("SELECT p.*,c.market FROM proposals p JOIN campaigns c ON p.campaign=c.id ORDER BY p.created DESC LIMIT 100"),"batches":store.rows("SELECT * FROM batches ORDER BY created DESC LIMIT 50"),"campaigns":store.rows("SELECT * FROM campaigns ORDER BY created DESC LIMIT 50"),"jobs":store.rows("SELECT id,stage,status,model,effort,error,updated FROM jobs ORDER BY created DESC LIMIT 100")}

@app.get("/api/experiments/{ident}")
def experiment(ident:str):
    candidate=store.one("SELECT * FROM candidates WHERE id=?",(ident,))
    if not candidate: raise HTTPException(404,"Unknown experiment")
    artifacts=store.rows("SELECT * FROM artifacts WHERE id IN (?,?,?) OR parent IN (?,?)",(candidate["artifact"],candidate["review"],candidate["evaluation"],candidate["artifact"],ident))
    return {"candidate":candidate,"artifacts":artifacts,"evaluations":store.rows("SELECT * FROM evaluations WHERE candidate=? ORDER BY created",(ident,)),"qualification_reviews":store.rows("SELECT * FROM qualification_reviews WHERE candidate=?",(ident,))}

@app.get("/api/artifacts/{ident}")
def artifact(ident:str):
    value=store.one("SELECT * FROM artifacts WHERE id=?",(ident,))
    if not value: raise HTTPException(404,"Unknown artifact")
    return value

@app.get("/api/opportunities")
def opportunities():
    return {"opportunities":store.rows("SELECT * FROM opportunities ORDER BY created DESC LIMIT 100"),"notifications":store.rows("SELECT * FROM notifications ORDER BY created DESC LIMIT 100"),"qualified":store.rows("SELECT * FROM paper_strategies WHERE status='qualified'")}

@app.get("/api/portfolio")
def portfolio(): return runtime.paper.portfolio()

@app.get("/api/data-health")
def health():
    return {"sources":store.rows("SELECT * FROM sources ORDER BY updated DESC LIMIT 200"),"universe":runtime.data.universe.summary(),"snapshots":store.rows("SELECT id,market,instrument,created,start,end,rows,metadata FROM snapshots ORDER BY created DESC LIMIT 100"),"discovered":store.rows("SELECT * FROM source_registry ORDER BY created DESC LIMIT 50"),"last_collection":store.get("last_collection"),"credential_status":{"alpaca":bool(os.getenv("APCA_API_KEY_ID") and os.getenv("APCA_API_SECRET_KEY")),"sec":bool(os.getenv("SEC_USER_AGENT"))}}

@app.get('/api/universe/{market}')
def universe(market:str,offset:int=0,limit:int=100):
    if market not in ('equities','crypto') or offset<0 or not 1<=limit<=200: raise HTTPException(400,'Invalid universe page')
    return {'instruments':store.rows('SELECT * FROM universe_instruments WHERE market=? ORDER BY instrument LIMIT ? OFFSET ?',(market,limit,offset)), 'summary':runtime.data.universe.summary()[market]}

@app.post("/api/data/import-kraken")
async def import_archive(request:Request):
    body=await request.json()
    try: return {"snapshot":runtime.data.import_kraken_archive(body["filename"],body["pair"])}
    except Exception as exc: raise HTTPException(400,str(exc))

@app.post("/api/paper/{candidate}/retire")
def retire(candidate:str):
    if store.one("SELECT id FROM positions WHERE candidate=?",(candidate,)): raise HTTPException(409,"Wait for the existing paper position to close before retiring")
    store.execute("UPDATE paper_strategies SET status='retired',qualified_until=NULL WHERE candidate=?",(candidate,))
    store.execute("UPDATE candidates SET state='Retired' WHERE id=?",(candidate,))
    store.artifact("retirement",{"candidate":candidate,"at":now()})
    return {"retired":candidate}

dist=ROOT/"frontend/dist"
if (dist/"assets").exists(): app.mount("/assets",StaticFiles(directory=dist/"assets"),name="assets")

@app.get("/{path:path}")
def index(path:str):
    if path.startswith("api/"): raise HTTPException(404,"Unknown API route")
    if not (dist/"index.html").exists(): return JSONResponse({"message":"Build the frontend using scripts/Setup.ps1"},status_code=503)
    return FileResponse(dist/"index.html")
