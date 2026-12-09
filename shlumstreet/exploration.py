"""Proposal diversity and research memory, with no access to final-sample results."""
import ast
from copy import deepcopy
import hashlib
import json
import math
import re
from .config import EXPLORATION_SLOTS

BUILTIN_ENTRY = {
    'momentum': 'Enter when the lookback close return exceeds threshold.',
    'reversal': 'Enter when the lookback close return is below negative threshold.',
    'lead_lag': 'Enter when peer lookback return exceeds threshold and own return is below half the peer return.',
    'filing_drift': 'Enter when a filing for this instrument became available within the last day and lookback close return exceeds threshold.',
    'related_contract': 'Enter when a verified related-contract probability lower bound exceeds the current close by threshold.',
    'calibration': 'Enter when at least 100 settled comparables exist and their mean outcome exceeds the current close by threshold.',
}
BUILTIN_EXIT = 'Exit when the entry condition is false or hold_bars is reached; execution and sample-end liquidation are application controlled.'


def key(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def normalized_text(value):
    return " ".join(str(value).lower().split())


def canonical_strategy(strategy):
    """Ignore formatting/comments, not variable names or executable changes."""
    identity = deepcopy(strategy)
    parameters = identity.get("parameters", {})
    for field in ("lookback", "hold_bars"):
        if field in parameters:
            parameters[field] = int(parameters[field])
    if "threshold" in parameters:
        parameters["threshold"] = float(parameters["threshold"])
    code = identity.get("code", "")
    if code:
        try:
            tree = ast.parse(code)
            # Docstrings can affect introspection, so preserve them. AST removes only
            # whitespace and comments, which cannot change this strategy's behavior.
            identity["code"] = ast.dump(tree, annotate_fields=True, include_attributes=False)
        except (SyntaxError, ValueError):
            identity["code"] = code.replace("\r\n", "\n").strip()
    else:
        identity["code"] = ""
    return key(identity)


def policy(settings, allocation):
    level = settings.get("exploration_level", "balanced")
    return {"version": 1, "level": level,
            "new_direction": (allocation - 1) % 10 + 1 in EXPLORATION_SLOTS[level],
            "independent_proposals": settings.get("independent_proposals", True)}


def proposal_key(proposal, instrument):
    implementation = proposal.get("implementation", "custom")
    values = {"instrument": instrument, "implementation": implementation,
              "parameters": {"lookback": int(proposal["lookback"]), "threshold": float(proposal["threshold"]), "hold_bars": int(proposal["hold_bars"])}}
    if implementation == "custom":
        values.update({field: normalized_text(proposal.get(field, "")) for field in ("mechanism", "entry_rule", "exit_rule")})
        values["required_inputs"] = sorted(set(normalized_text(x) for x in proposal.get("required_inputs", [])))
    return key(values)


def validate_proposal(proposal):
    for field in ("name", "rationale", "mechanism", "entry_rule", "exit_rule", "novelty_reason"):
        value = proposal.get(field)
        if not isinstance(value, str) or not value.strip() or len(value) > 2000:
            raise ValueError("Proposal requires bounded text for " + field)
    inputs = proposal.get("required_inputs")
    if not isinstance(inputs, list) or not inputs or len(inputs) > 12 or any(not isinstance(x, str) or not x.strip() or len(x) > 120 for x in inputs):
        raise ValueError("Proposal must declare its required input IDs")
    for field in ("lookback", "hold_bars"):
        value = proposal.get(field)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or int(value) != value or not (2 if field == "lookback" else 1) <= value <= 120:
            raise ValueError("Unsupported strategy parameter: " + field)
    value = proposal.get("threshold")
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not 0 < value <= .5:
        raise ValueError("Unsupported threshold")


def history(store, market, instrument, family, limit=24):
    # Only development evaluation artifacts are joined. No candidate state/reason,
    # holdout evaluation, paper P&L or qualification field enters proposal context.
    rows = store.rows("""SELECT c.id,c.strategy,c.review,c.created,a.content,
        e.metrics,ea.kind AS evaluation_kind FROM candidates c
        JOIN artifacts a ON a.id=c.artifact
        LEFT JOIN evaluations e ON e.id=c.evaluation
        LEFT JOIN artifacts ea ON ea.id=e.artifact
        WHERE c.market=? ORDER BY c.created DESC LIMIT 240""", (market,))
    rows.sort(key=lambda row: (json.loads(row['strategy']).get('instrument') != instrument,
                               json.loads(row['strategy']).get('kind') != family))
    records = []
    for row in rows[:limit]:
        strategy = json.loads(row["strategy"])
        proposal = json.loads(row["content"]).get("proposal", {})
        development = {"status": "Registered; no reviewed development feedback"}
        if row["review"] and row["evaluation_kind"] == "evaluation":
            metrics = json.loads(row["metrics"])
            review = store.one("SELECT content FROM artifacts WHERE id=?", (row["review"],))
            verdict = json.loads(review["content"]) if review else {}
            development = {"status": "Reviewed development", "net_usd": metrics.get("net_usd"),
                           "trades": metrics.get("trades"), "verdict": verdict.get("verdict"),
                           "findings": verdict.get("findings", [])[:8]}
        rejection = store.one("""SELECT content FROM artifacts WHERE kind='rejection' AND parent=?
            AND json_extract(content,'$.reason') NOT LIKE 'Consumed %' ORDER BY created DESC LIMIT 1""", (row["id"],))
        if rejection:
            development["rejection"] = json.loads(rejection["content"]).get("reason", "")[:500]
        records.append({"id": row["id"], "instrument": strategy.get("instrument"), "implementation": strategy.get("kind"),
                        "parameters": strategy.get("parameters", {}), "code_hash": key(strategy.get("code", "")),
                        "name": proposal.get("name", "")[:150], "mechanism": proposal.get("mechanism", proposal.get("rationale", ""))[:650],
                        "entry_rule": proposal.get("entry_rule", "")[:500], "exit_rule": proposal.get("exit_rule", "")[:250],
                        "development": development})
    pending = store.rows("""SELECT p.id,p.content,p.status,p.reason FROM proposals p JOIN campaigns c ON p.campaign=c.id
        WHERE c.market=? AND p.status IN ('blocked_data','needs_distinction','awaiting_coding')
        ORDER BY p.created DESC LIMIT 8""", (market,))
    for row in pending:
        proposal = json.loads(row["content"])
        records.append({"id": row["id"], "name": proposal.get("name", "")[:150], "mechanism": proposal.get("mechanism", "")[:650],
                        "implementation": proposal.get("implementation"), "parameters": {k: proposal[k] for k in ("lookback", "threshold", "hold_bars")},
                        "development": {"status": row["status"], "rejection": row["reason"]}})
    return records


def nearest(proposal, records):
    tokens = set(re.findall(r"[a-z0-9]+", normalized_text(proposal.get("mechanism", "") + " " + proposal.get("entry_rule", ""))))
    matches = []
    for record in records:
        words = set(re.findall(r"[a-z0-9]+", normalized_text(record.get("mechanism", "") + " " + record.get("entry_rule", ""))))
        similarity = len(tokens & words) / max(1, len(tokens | words))
        near_parameters = False
        if record.get("implementation") == proposal.get("implementation") != "custom":
            previous = record.get("parameters", {})
            if all(field in previous for field in ("lookback", "threshold", "hold_bars")):
                distance = max(abs(float(proposal[field]) - float(previous[field])) / max(abs(float(previous[field])), .0001)
                               for field in ("lookback", "threshold", "hold_bars"))
                near_parameters = distance <= .15
        if similarity >= .5 or near_parameters:
            matches.append({"id": record["id"], "text_similarity": round(similarity, 3), "near_parameters": near_parameters})
    return sorted(matches, key=lambda value: (value["near_parameters"], value["text_similarity"]), reverse=True)[:5]
