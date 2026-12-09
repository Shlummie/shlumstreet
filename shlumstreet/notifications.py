"""The sole notification path. Operational events never reach this module."""
import asyncio
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import subprocess
from .data import epoch
from .store import now, encode, uid

def eligible(opportunity,settings,at=None):
    at=at or now()
    required=("paper_qualified","integrity_pass","qualification_valid","trigger","venue_eligible","cost_verified","liquidity_ok","sizing_ok","capital_ok","fresh_executable_quote")
    reasons=[key for key in required if opportunity.get(key) is not True]
    numbers={}
    for field in ("expected_net_usd","lower_bound_net_usd","risk_usd","entry","quantity"):
        value=opportunity.get(field)
        if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value) or value<=0:
            reasons.append(field)
        else: numbers[field]=value
    if numbers.get("expected_net_usd",0)<settings["min_net_edge_usd"]: reasons.append("edge")
    if numbers.get("risk_usd",math.inf)>settings["capital"]*settings["max_position_fraction"]: reasons.append("position cap")
    try:
        if not 0<=epoch(at)-epoch(opportunity["quote_at"])<=settings["max_quote_age_seconds"]: reasons.append("stale quote")
        if epoch(opportunity["expires"])<=epoch(at): reasons.append("expired")
    except (ValueError,KeyError,TypeError,AttributeError): reasons.append("timestamps")
    return not reasons,reasons

async def windows_toast(fields,root):
    if os.name!="nt": return False,"Windows notifications are unavailable on this OS"
    # Text enters through a JSON file, never interpolated PowerShell code.
    path=root/"toast.json"
    path.write_text(json.dumps(fields),encoding="utf-8")
    script=Path(__file__).resolve().parent.parent/"scripts"/"Notify.ps1"
    proc=await asyncio.create_subprocess_exec("powershell.exe","-NoProfile","-NonInteractive","-ExecutionPolicy","Bypass","-File",str(script),"-Payload",str(path),stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.DEVNULL,creationflags=subprocess.CREATE_NO_WINDOW)
    try:
        await asyncio.wait_for(proc.wait(),3)
        return proc.returncode==0,"Submitted to Windows" if proc.returncode==0 else "Windows notification submission failed"
    except TimeoutError:
        proc.kill()
        return False,"Windows notification submission timed out"

class Notifier:
    def __init__(self,store,sender=windows_toast): self.store=store; self.sender=sender
    async def consider(self,fields):
        settings=self.store.get("settings")
        allowed,reasons=eligible(fields,settings)
        if not allowed: return {"notified":False,"reasons":reasons}
        ident=uid("opportunity_")
        episode=fields["episode"]
        with self.store.transaction() as con:
            con.execute("INSERT OR IGNORE INTO opportunities VALUES (?,?,?,?,?,?,?,1)",(ident,fields["candidate"],fields["instrument"],episode,now(),fields["expires"],encode(fields)))
            saved=con.execute("SELECT id FROM opportunities WHERE episode=?",(episode,)).fetchone()
            ident=saved[0]
            if not settings["notifications_enabled"]: return {"notified":False,"opportunity":ident,"reasons":["desktop notifications disabled"]}
            # Reserve before dispatch. At-most-once even if Windows crashes after submission.
            inserted=con.execute("INSERT OR IGNORE INTO notifications VALUES (?,?,?,'reserved','')",(episode,ident,now())).rowcount
        if not inserted: return {"notified":False,"opportunity":ident,"reasons":["already notified"]}
        payload={"title":f"ShlumStreet · {fields['instrument']}","body":f"{fields['entry_condition']} · expires {fields['expires']} · expected net ${fields['expected_net_usd']:.2f} · risk ${fields['risk_usd']:.2f}","url":"http://127.0.0.1:8765/#opportunities/"+ident}
        ok,detail=await self.sender(payload,self.store.root)
        self.store.execute("UPDATE notifications SET status=?,detail=? WHERE episode=?",("sent" if ok else "failed",detail,episode))
        return {"notified":ok,"opportunity":ident,"reasons":[]}
