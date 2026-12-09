import asyncio
import json
import os
from pathlib import Path
import shutil
import subprocess
from .store import uid, digest

def docker():
    return shutil.which("docker") or r"C:\Program Files\Docker\Docker\resources\bin\docker.exe"

async def command(*args,timeout=10):
    proc=await asyncio.create_subprocess_exec(docker(),*args,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
    try:
        out,err=await asyncio.wait_for(proc.communicate(),timeout)
        return proc.returncode,out.decode(errors="replace"),err.decode(errors="replace")
    except BaseException:
        if proc.returncode is None: proc.kill()
        raise

class Sandbox:
    def __init__(self,store): self.store=store; self.workers=set();self.image_id=None
    async def setup(self):
        try:
            code,out,err=await command("info","--format","{{.ServerVersion}}",timeout=5)
            if code: return {"ready":False,"detail":"Start Docker Desktop with Linux containers"}
            code,out,err=await command("image","inspect","shlumstreet-worker:1","--format","{{.Id}}",timeout=5)
            self.image_id=out.strip() if code==0 else None
            return {"ready":code==0,"detail":out.strip() if code==0 else "Run scripts/Setup.ps1 -BuildWorker"}
        except Exception: return {"ready":False,"detail":"Docker Desktop is unavailable"}
    def worker(self,code,image=None): return Worker(self,code,image)
    async def stop(self):
        await asyncio.gather(*(w.close() for w in list(self.workers)),return_exceptions=True)
        # Includes owned workers left behind by a previous app process.
        label="shlumstreet.owner="+digest(str(self.store.root))[:16]
        try:
            _,out,_=await command("ps","-aq","--filter","label="+label,timeout=2)
            identifiers=out.split()
            if identifiers: await command("rm","-f",*identifiers,timeout=3)
        except Exception: pass

class Worker:
    def __init__(self,owner,code,image=None): self.owner=owner; self.code=code; self.proc=None; self.name=uid("shlum-"); self.state={};self.image=image or owner.image_id or 'shlumstreet-worker:1'
    async def __aenter__(self):
        settings=self.owner.store.get("settings")
        root=self.owner.store.root/"workers"/digest(self.code)
        root.mkdir(parents=True,exist_ok=True)
        (root/"strategy.py").write_text(self.code,encoding="utf-8")
        self.owner.workers.add(self)
        args=[docker(),"run","--rm","-i","--name",self.name,"--label","shlumstreet.owner="+digest(str(self.owner.store.root))[:16],"--network","none","--read-only","--cap-drop","ALL","--security-opt","no-new-privileges","--pids-limit","32","--memory",f"{settings['worker_memory_mb']}m","--cpus",str(settings["worker_cpus"]),"--user","65534:65534","--tmpfs","/tmp:rw,noexec,nosuid,size=64m","--log-driver","none","--mount",f"type=bind,src={root},dst=/strategy,readonly","shlumstreet-worker:1"]
        args[-1]=self.image
        self.proc=await asyncio.create_subprocess_exec(*args,stdin=asyncio.subprocess.PIPE,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.DEVNULL,limit=65536,creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
        return self
    async def observe(self,history,parameters,decision):
        from .evaluation import assert_observations
        assert_observations(history,decision)
        allowed={'source_at','available_at','instrument','open','high','low','close','volume'}
        # Actual collection dates and research annotations are evidence metadata,
        # not information a historical strategy was allowed to observe.
        visible=[{k:v for k,v in row.items() if k in allowed} for row in history[-500:]]
        request={"history":visible,"parameters":parameters,"decision_at":decision,"state":self.state}
        self.proc.stdin.write((json.dumps(request)+"\n").encode())
        await self.proc.stdin.drain()
        line=await asyncio.wait_for(self.proc.stdout.readline(),self.owner.store.get("settings")["worker_idle_seconds"])
        if not line: raise RuntimeError("Generated worker exited without a signal")
        answer=json.loads(line)
        if "error" in answer: raise RuntimeError(answer["error"])
        self.state=answer.get("state",{})
        return answer["target"]
    async def close(self):
        try: await command("rm","-f",self.name,timeout=3)
        except Exception: pass
        if self.proc and self.proc.returncode is None:
            self.proc.kill()
            await self.proc.wait()
        self.owner.workers.discard(self)
    async def __aexit__(self,*args): await self.close()
