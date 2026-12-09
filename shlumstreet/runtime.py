"""Durable background session. Browser lifetime does not own research lifetime."""
import asyncio
from datetime import datetime,timedelta,timezone
import json
import time
import shutil
from .codex import Codex, QuotaExhausted, ModelUnavailable, SetupRequired
from .data import DataHub
from .notifications import Notifier
from .paper import Paper
from .research import Research
from .sandbox import Sandbox
from .store import now,encode,uid
from .config import PROMPT_VERSION

class Runtime:
    def __init__(self,store,provider=None,sender=None):
        self.store=store; self.codex=provider or Codex(store); self.data=DataHub(store); self.sandbox=Sandbox(store)
        self.notifier=Notifier(store,**({"sender":sender} if sender else {}))
        self.research=Research(store,self.data,self.sandbox); self.paper=Paper(store,self.data,self.sandbox,self.notifier)
        self.tasks=set(); self.jobs={}; self.lifecycle=asyncio.Lock(); self.setup_state={"ready":False}; self.last_tick=time.time(); self.setup_task=None

    async def setup(self):
        auth,docker=await asyncio.gather(self.codex.setup(),self.sandbox.setup())
        self.setup_state={"ready":auth["ready"],"codex":auth,"docker":docker,"checked":now()}
        self.store.set("setup",self.setup_state)
        if auth["ready"]:
            self.reconsider_waiting()
        return self.setup_state

    def selection(self,job):
        frozen={"model":job["model"],"effort":job["effort"]} if job.get("model") else None
        return self.codex.resolve(job["stage"],frozen=frozen)

    def reconsider_waiting(self,changed_stages=()):
        for job in self.store.rows("SELECT * FROM jobs WHERE status='waiting'"):
            try:
                saved=self.store.get('job_output:'+job['id'])
                if saved is None and job['stage'] in changed_stages and job.get('model'):
                    selection=self.codex.resolve(job['stage'])
                    self.store.artifact('waiting_job_routing_change',{'job':job['id'],'before':{'model':job['model'],'effort':job['effort']},'after':selection,'reason':'Operator changed the waiting stage selection'})
                    self.store.execute('UPDATE jobs SET model=?,effort=? WHERE id=?',(selection['model'],selection['effort'],job['id']))
                    job.update(selection)
                if job['stage']=='coding' and not self.setup_state.get('docker',{}).get('ready'): continue
                if saved is None:
                    self.selection(job)
                with self.store.transaction() as con:
                    con.execute("UPDATE jobs SET status='ready',error=NULL WHERE id=? AND status='waiting'",(job['id'],))
                    con.execute("UPDATE batches SET status=? WHERE id=? AND status='waiting'",('review' if job['stage']=='review' else 'open',json.loads(job['payload']).get('batch')))
            except ModelUnavailable: pass

    def spawn(self,coro):
        task=asyncio.create_task(coro)
        self.tasks.add(task);task.add_done_callback(self.tasks.discard)
        return task

    async def start(self,resume=False):
        async with self.lifecycle:
            state=self.store.get("session")
            if state["status"]=="running": return state
            if state["status"] in ("paused","quota_paused","stopped") and not resume:
                raise ValueError("Use Resume to continue the checkpointed session")
            if not self.setup_state.get("ready"):
                await self.setup()
            if not self.setup_state.get("ready"): raise SetupRequired("Codex ChatGPT authentication and an available account catalog are required")
            # A user click is the only transition out of quota_paused.
            self.store.recover()
            state={**state,"status":"running","reason":"Autonomous research active","started":state.get("started") or now(),"resumed":now()}
            self.store.set("session",state)
            await self.sandbox.stop()
            self.store.event("resume" if resume else "start","Session active; gaps reconcile through read-only collectors")
            self.last_tick=time.time()
            self.spawn(self.collector())
            self.spawn(self.loop())
            return state

    async def stop(self,status="stopped",reason="Stopped by operator; checkpoint saved"):
        async with self.lifecycle:
            state=self.store.get("session")
            self.store.set("session",{**state,"status":status,"reason":reason,"checkpoint":now()})
            current=asyncio.current_task()
            targets=[t for t in self.tasks if t is not current and not t.done()]
            for task in targets: task.cancel()
            try:
                await asyncio.wait_for(asyncio.gather(self.codex.cancel_all(),self.sandbox.stop(),*targets,return_exceptions=True),timeout=7)
            except TimeoutError:
                try: await asyncio.wait_for(self.codex.close(),1.5)
                except TimeoutError:
                    if getattr(self.codex,'proc',None) and self.codex.proc.returncode is None: self.codex.proc.kill()
            self.store.execute("UPDATE jobs SET status='ready',lease=NULL,updated=? WHERE status='running'",(now(),))
            self.store.set("checkpoint",{"at":now(),"session":state["id"],"pending_jobs":self.store.one("SELECT count(*) AS n FROM jobs WHERE status IN ('ready','waiting','retry')")["n"]})
            self.store.event("checkpoint",reason)
            return self.store.get("session")

    async def collector(self):
        while self.store.get("session")["status"]=="running":
            try:
                await self.data.collect()
                self.store.set("last_collection",now())
            except asyncio.CancelledError: raise
            except Exception as exc: self.store.event("collector_failure",str(exc)[:500])
            await asyncio.sleep(self.store.get("settings")["collector_interval_seconds"])

    async def loop(self):
        iteration=0
        while self.store.get("session")["status"]=="running":
            try:
                stamp=time.time()
                if shutil.disk_usage(self.store.root).free<2*1024**3:
                    self.spawn(self.stop('paused','Disk space below 2 GB; checkpoint saved'))
                    return
                if stamp-self.last_tick>120:
                    self.store.artifact("data_gap",{"start":self.last_tick,"end":stamp,"policy":"No synthetic paper fills; reconcile using current observations"})
                self.last_tick=stamp
                self.jobs={k:v for k,v in self.jobs.items() if not v.done()}
                settings=self.store.get("settings")
                for _ in range(max(0,settings["concurrency"]-len(self.jobs))):
                    job=self.store.reserve()
                    if not job: break
                    task=self.spawn(self.run_job(job));self.jobs[job["id"]]=task
                await self.paper.tick()
                await self.research.advance()
                await self.research.allocate()
                iteration+=1
                if iteration%20==0:
                    await self.setup()
                self.store.set("heartbeat",now())
            except asyncio.CancelledError: raise
            except Exception as exc: self.store.event("scheduler_failure",str(exc)[:500])
            await asyncio.sleep(self.store.get("settings")["research_interval_seconds"])

    async def run_job(self,job):
        ident=job["id"]
        try:
            if job["stage"]=="coding" and not self.setup_state.get("docker",{}).get("ready"):
                raise ModelUnavailable("Experiment coding is waiting for the isolated Docker worker")
            result=self.store.get("job_output:"+ident)
            if result is None:
                selection=self.selection(job)
                request=self.store.get('job_request:'+ident)
                if request is None:
                    prompt,schema=self.research.prompt(job)
                    request={'prompt':prompt,'schema':schema,'prompt_version':PROMPT_VERSION}
                    self.store.set('job_request:'+ident,request)
                self.store.execute("UPDATE jobs SET model=?,effort=?,prompt_version=? WHERE id=?",(selection["model"],selection["effort"],request['prompt_version'],ident))
                prompt,schema=request['prompt'],request['schema']
                result=await self.codex.run(job["stage"],prompt,schema,selection,job_id=ident)
                result['provenance']['prompt_version']=request['prompt_version']
            # Freeze provider output before downstream work, so resumes can reuse it.
            self.store.set("job_output:"+ident,result)
            provenance=result['provenance']
            self.store.execute("UPDATE jobs SET model=?,effort=?,prompt_version=? WHERE id=?",(provenance['model'],provenance.get('effort'),provenance.get('prompt_version'),ident))
            artifact=await self.research.accept(job,result)
            self.store.execute("UPDATE jobs SET status='completed',result=?,usage=?,lease=NULL,retry_at=NULL,updated=?,error=NULL WHERE id=?",(artifact,encode(provenance.get("usage",{})),now(),ident))
        except QuotaExhausted:
            self.store.execute("UPDATE jobs SET status='ready',lease=NULL,error='Quota exhausted; awaiting explicit Resume' WHERE id=?",(ident,))
            self.spawn(self.stop("quota_paused","Codex allowance exhausted; press Resume when ready"))
        except ModelUnavailable as exc:
            self.store.execute("UPDATE jobs SET status='waiting',lease=NULL,error=?,updated=? WHERE id=?",(str(exc),now(),ident))
            payload=json.loads(job['payload'])
            if payload.get('batch'): self.store.execute("UPDATE batches SET status='waiting' WHERE id=?",(payload['batch'],))
        except asyncio.CancelledError:
            self.store.execute("UPDATE jobs SET status='ready',lease=NULL,updated=? WHERE id=? AND status='running'",(now(),ident))
            raise
        except Exception as exc:
            failures=job.get("failures",0)+1
            status="failed" if failures>=3 else "retry"
            retry_at=(datetime.now(timezone.utc)+timedelta(seconds=30*2**(failures-1))).isoformat() if status=='retry' else None
            self.store.execute("UPDATE jobs SET status=?,failures=?,retry_at=?,lease=NULL,error=?,updated=? WHERE id=?",(status,failures,retry_at,str(exc)[:1000],now(),ident))
            self.store.artifact("job_failure",{"job":ident,"stage":job["stage"],"failure":failures,"reason":str(exc)[:1000],"retry_at":retry_at})
            if status=="failed":
                payload=json.loads(job["payload"])
                if payload.get("candidate"): self.research.reject(payload["candidate"],"Required AI stage failed after transient retries")
                if payload.get('proposal_id'):
                    self.store.execute("UPDATE proposals SET status='rejected',reason='Implementation failed after transient retries' WHERE id=?",(payload['proposal_id'],))
                if payload.get("batch"):
                    if payload.get('exploration') and job['stage'] in ('source','hypothesis','coding'):
                        # A failed independent branch must not discard its siblings.
                        waiting=self.store.one("SELECT 1 AS n FROM jobs WHERE json_extract(payload,'$.batch')=? AND status='waiting'",(payload['batch'],))
                        self.store.execute("UPDATE batches SET status=? WHERE id=?",('waiting' if waiting else 'open',payload['batch']))
                    else: self.research.finish(payload["batch"],0,"Unrepairable job; moved to other research")

    def usage(self):
        total={"input_tokens":0,"output_tokens":0,"cached_input_tokens":0,"reasoning_output_tokens":0,"total_tokens":0}
        for row in self.store.rows("SELECT usage FROM ai_turns WHERE session=?",(self.store.get('session')['id'],)):
            value=json.loads(row["usage"])
            last=value.get("total",value)
            for target,source in (("input_tokens","inputTokens"),("output_tokens","outputTokens"),("cached_input_tokens","cachedInputTokens"),("reasoning_output_tokens","reasoningOutputTokens"),("total_tokens","totalTokens")):
                total[target]+=int(last.get(source,0) or 0)
        return {"session":total,"account":self.store.get("account_limits",{}),"note":"Session counts are reported model usage. Account windows are percentages with reset times, not a known token balance."}

    async def close(self):
        if self.store.get("session")["status"]=="running": await self.stop("paused","Application closed; Resume restores checkpoint")
        await self.codex.close()
        await self.data.fetcher.close()
