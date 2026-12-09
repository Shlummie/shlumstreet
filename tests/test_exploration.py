"""Two focused scenarios for exploration, durable novelty and data boundaries."""
import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import importlib
import json
from fastapi.testclient import TestClient
from shlumstreet import config, exploration
from shlumstreet.runtime import Runtime
from shlumstreet.store import Store, encode, now


def idea(**changes):
    return {"name": "Volume-conditioned continuation", "rationale": "Refutable response to increased participation; could fail after costs.",
            "mechanism": "Increased participation can change price continuation after a completed bar.",
            "entry_rule": "Enter when recent volume is above its trailing mean and return is positive.",
            "exit_rule": "Exit after three bars or when continuation ceases.",
            "implementation": "custom", "required_inputs": ["ohlcv"],
            "novelty_reason": "Unlike plain momentum, this conditions entry on observed relative volume rather than only changing a return threshold.",
            "lookback": 3, "threshold": .01, "hold_bars": 3, "code": "", **changes}


def freeze(runtime):
    began = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = [{"source_at": (began + timedelta(hours=4*i)).isoformat(),
             "available_at": (began + timedelta(hours=4*i+4)).isoformat(),
             "arrived_at": now(), "instrument": "TEST", "open": 100+i*.1,
             "high": 102+i*.1, "low": 99+i*.1, "close": 101+i*.1, "volume": 10000.}
            for i in range(300)]
    return runtime.data.freeze('crypto', 'TEST', rows, {'interval_seconds': 14400, 'fee_rate': .001, 'cost_version': 'fixture'})


def test_exploration_pipeline_routing_frozen_policy_and_repeat_reuse(tmp_path):
    async def scenario():
        store = Store(tmp_path)
        settings = store.get('settings')
        settings.update(exploration_level='aggressive', independent_proposals=True)
        settings['models']['hypothesis'] = {'model': 'proposer', 'effort': 'high'}
        settings['models']['coding'] = {'model': 'coder', 'effort': 'low'}
        store.set('settings', settings)

        class Fake:
            def __init__(self): self.calls = []
            def resolve(self, stage, frozen=None): return frozen or {'model': settings['models'][stage]['model'] or 'source', 'effort': settings['models'][stage]['effort'] or 'low'}
            async def run(self, stage, prompt, schema, selection, job_id=None):
                self.calls.append((stage, prompt, schema, selection))
                if stage == 'source': content = {'mechanism': 'Volume conditions', 'sources': [], 'limitations': []}
                elif stage == 'hypothesis': content = {'candidates': [idea(), idea(name='Requires missing books', mechanism='Queue imbalance changes continuation', required_inputs=['ohlcv', 'order_book'])]}
                else: content = {k: v for k, v in idea(code='def on_bar(history, state, parameters):\n    return 1.0\n').items() if k in ('name', 'rationale', 'lookback', 'threshold', 'hold_bars', 'code')}
                return {'content': content, 'provenance': {**selection, 'usage': {}, 'prompt_version': 'fake'}}
            async def close(self): pass

        fake = Fake()
        runtime = Runtime(store, provider=fake)
        runtime.sandbox.image_id = 'sha256:fixture'
        runtime.setup_state = {'docker': {'ready': True}}
        freeze(runtime)
        store.set('allocation_count', 1)  # Aggressive slot 2 is a new direction.
        await runtime.research.allocate()
        source_jobs = store.rows("SELECT * FROM jobs WHERE stage='source' ORDER BY created")
        assert len(source_jobs) == 2
        payloads = [json.loads(j['payload']) for j in source_jobs]
        assert payloads[0]['lens'] != payloads[1]['lens']
        assert all(p['proposal_limit'] == 4 and p['family']['kind'] == 'custom' for p in payloads)
        # Changing settings cannot change a reserved batch's policy or memory.
        settings['exploration_level'] = 'focused'
        settings['independent_proposals'] = False
        store.set('settings', settings)
        while job := store.reserve():
            await runtime.run_job(job)
        assert not store.rows("SELECT * FROM jobs WHERE status<>'completed'")
        assert [call[3]['model'] for call in fake.calls if call[0] == 'coding'] == ['coder']
        assert all(call[3]['model'] == 'proposer' and call[2]['properties']['candidates']['maxItems'] == 4 for call in fake.calls if call[0] == 'hypothesis')
        assert all('"level":"aggressive"' in call[1] for call in fake.calls if call[0] in ('source', 'hypothesis'))
        proposals = store.rows('SELECT * FROM proposals ORDER BY trial')
        assert len(proposals) == 2  # Identical independent proposals are recorded once.
        assert {p['status'] for p in proposals} == {'registered', 'blocked_data'}
        candidate = store.one('SELECT * FROM candidates')
        assert candidate['trial'] == next(p['trial'] for p in proposals if p['status'] == 'registered')
        assert 'order_book' in next(p['reason'] for p in proposals if p['status'] == 'blocked_data')
        # Re-accept saved output as after an interrupted dispatch: no new turn/job/trial.
        completed = store.one("SELECT * FROM jobs WHERE stage='hypothesis' ORDER BY created LIMIT 1")
        await runtime.run_job(completed)
        assert len(fake.calls) == 5 and store.one('SELECT count(*) AS n FROM jobs')['n'] == 5
        assert store.one('SELECT count(*) AS n FROM proposals')['n'] == 2
        code_job = store.one("SELECT * FROM jobs WHERE stage='coding'")
        payload = json.loads(code_job['payload'])
        equivalent = {**payload['proposal'], 'name': 'Renamed', 'code': '# Cosmetic comment\ndef on_bar( history, state, parameters ):\n    return 1.0  # same result\n'}
        assert runtime.research.register(payload, equivalent) == candidate['id']
        assert store.one('SELECT count(*) AS n FROM candidates')['n'] == 1
        observed = []
        class Worker:
            async def observe(self, history, parameters, decision):
                assert all(row['available_at'] <= decision for row in history)
                observed.append(decision)
                return 1.
        @asynccontextmanager
        async def worker(*args): yield Worker()
        runtime.sandbox.worker = worker
        first = await runtime.research.run_eval(candidate, 0)
        count = len(observed)
        second = await runtime.research.run_eval(candidate, 0)
        assert first == second and len(observed) == count > 0
        assert store.one('SELECT count(*) AS n FROM notifications')['n'] == 0
        await runtime.close()
    asyncio.run(scenario())


def test_history_final_sample_boundary_trial_accounting_and_settings(tmp_path, monkeypatch):
    async def scenario():
        store = Store(tmp_path)
        # Existing workspaces acquire controls while retaining all saved selections.
        settings = store.get('settings')
        del settings['exploration_level']; del settings['independent_proposals']
        settings['models']['review']['model'] = 'saved-reviewer'
        store.set('settings', settings)
        store = Store(tmp_path)
        assert store.get('settings')['models']['review']['model'] == 'saved-reviewer'
        assert store.get('settings')['exploration_level'] == 'balanced'
        for level, expected in [('focused', 2), ('balanced', 4), ('aggressive', 5)]:
            values = [exploration.policy({'exploration_level': level}, n)['new_direction'] for n in range(1, 11)]
            assert sum(values) == expected and values[4] and values[9]
        runtime = Runtime(store)
        snapshot = freeze(runtime)
        family = store.one("SELECT * FROM families WHERE id='crypto_custom'")
        campaign = runtime.research.campaign(store.one('SELECT * FROM snapshots WHERE id=?', (snapshot,)), family)
        store.execute("INSERT INTO batches(id,campaign,family) VALUES ('b',?,?)", (campaign['id'], family['id']))
        payload = {'family': family, 'campaign': campaign, 'batch': 'b', 'snapshot': snapshot, 'instrument': 'TEST',
                   'exploration': exploration.policy({'exploration_level': 'aggressive'}, 2), 'available_inputs': ['ohlcv']}
        blocked = runtime.research.propose(payload, idea(required_inputs=['ohlcv', 'news']), {})
        near = runtime.research.propose(payload, idea(threshold=.011, novelty_reason='Different'), {})
        assert store.one('SELECT status FROM proposals WHERE id=?', (near,))['status'] == 'needs_distinction'
        assert store.one('SELECT status FROM proposals WHERE id=?', (blocked,))['status'] == 'blocked_data'
        code = idea(code='def on_bar(history, state, parameters):\n    return 0.0\n')
        runtime.sandbox.image_id = 'sha256:fixture'
        candidate = runtime.research.register(payload, code)
        assert store.one('SELECT trial FROM candidates WHERE id=?', (candidate,))['trial'] == 3
        review = store.artifact('ai_review', {'verdict': 'pass', 'findings': []})
        holdout = store.artifact('holdout_evaluation', {'secret': 'HOLDOUT_SECRET'})
        store.execute("INSERT INTO evaluations VALUES ('final',?,?,3,?,?,'key',?)", (candidate, snapshot, encode({'net_usd': 'HOLDOUT_SECRET'}), holdout, now()))
        store.execute("UPDATE candidates SET review=?,evaluation='final',state='Paper Qualified',reason='PAPER_SECRET' WHERE id=?", (review, candidate))
        store.artifact('rejection', {'reason': 'Consumed chronological holdout failed HOLDOUT_SECRET'}, parent=candidate)
        memory = exploration.history(store, 'crypto', 'TEST', 'custom')
        assert 'HOLDOUT_SECRET' not in encode(memory) and 'PAPER_SECRET' not in encode(memory)
        # Same family with extra rules must never silently execute as plain momentum.
        other = {**payload, 'family': store.one("SELECT * FROM families WHERE id='crypto_momentum'"), 'exploration': {**payload['exploration'], 'new_direction': False}}
        wrong = runtime.research.propose(other, idea(implementation='momentum'), {})
        assert store.one('SELECT status FROM proposals WHERE id=?', (wrong,))['status'] == 'rejected'
        assert store.one('SELECT count(*) AS n FROM jobs')['n'] == 0
        await runtime.close()
        return store
    store = asyncio.run(scenario())
    # No application lifespan/startup: this checks only the local settings API.
    monkeypatch.setattr(config, 'DATA', tmp_path)
    api = importlib.import_module('shlumstreet.api')
    monkeypatch.setattr(api, 'store', store)
    client = TestClient(api.app)
    response = client.put('/api/settings', headers={'X-Shlum-Token': api.token}, json={'exploration_level': 'aggressive', 'independent_proposals': False})
    assert response.status_code == 200
    assert response.json()['models']['review']['model'] == 'saved-reviewer'
    assert client.get('/api/settings').json()['exploration_level'] == 'aggressive'
    assert client.put('/api/settings', headers={'X-Shlum-Token': api.token}, json={'exploration_level': 'random'}).status_code == 400
    assert client.put('/api/settings', headers={'X-Shlum-Token': api.token}, json={'independent_proposals': 'yes'}).status_code == 400
    assert len(client.get('/api/experiments').json()['proposals']) == 3
    asyncio.run(api.runtime.close())
