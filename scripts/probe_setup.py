import asyncio
import json
import os
from dotenv import load_dotenv
from shlumstreet.config import DATA,ROOT
from shlumstreet.store import Store
from shlumstreet.codex import Codex
from shlumstreet.sandbox import Sandbox

async def main():
    load_dotenv(ROOT/'.env.local',override=False)
    store=Store(DATA)
    codex=Codex(store)
    try:
        result,docker=await asyncio.gather(codex.setup(),Sandbox(store).setup())
        print(json.dumps({"ready":result["ready"],"account":result["account"],"models":[{"model":m["model"],"default":m.get("isDefault"),"efforts":m.get("supportedReasoningEfforts")} for m in result["models"]],"runtime":result['runtime'],"error":result["error"],"docker":docker,"credentials":{"alpaca":bool(os.getenv('APCA_API_KEY_ID') and os.getenv('APCA_API_SECRET_KEY')),"sec":bool(os.getenv('SEC_USER_AGENT'))}}))
    finally: await codex.close()

if __name__=="__main__": asyncio.run(main())
