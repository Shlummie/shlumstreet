"""Container-only strategy runner. The host streams strictly as-of prefixes."""
import contextlib
import importlib.util
import json
import sys

spec=importlib.util.spec_from_file_location("strategy","/strategy/strategy.py")
module=importlib.util.module_from_spec(spec)
with contextlib.redirect_stdout(sys.stderr): spec.loader.exec_module(module)
state={}
for line in sys.stdin:
    try:
        request=json.loads(line)
        if 'state' in request: state=request['state']
        with contextlib.redirect_stdout(sys.stderr):
            result=module.on_bar(request["history"],state,request["parameters"])
        if isinstance(result,dict):
            state=result.get("state",state)
            result=result["target"]
        print(json.dumps({"target":result,"state":state},allow_nan=False),flush=True)
    except Exception as exc:
        print(json.dumps({"error":f"{type(exc).__name__}: {str(exc)[:500]}"}),flush=True)
