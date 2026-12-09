"""Transactional operational state and append-only evidence."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import uuid
from .config import DEFAULTS, FAMILIES

def now():
    return datetime.now(timezone.utc).isoformat()

def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)

def digest(value):
    return hashlib.sha256((value if isinstance(value, str) else encode(value)).encode()).hexdigest()

def uid(prefix=""):
    return prefix + uuid.uuid4().hex

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,created TEXT NOT NULL,kind TEXT NOT NULL,message TEXT NOT NULL,detail TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS artifacts(id TEXT PRIMARY KEY,created TEXT NOT NULL,kind TEXT NOT NULL,parent TEXT,content TEXT NOT NULL,hash TEXT NOT NULL,provenance TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS artifacts_no_update BEFORE UPDATE ON artifacts BEGIN SELECT RAISE(ABORT,'immutable artifact'); END;
CREATE TRIGGER IF NOT EXISTS artifacts_no_delete BEFORE DELETE ON artifacts BEGIN SELECT RAISE(ABORT,'immutable artifact'); END;
CREATE TABLE IF NOT EXISTS families(id TEXT PRIMARY KEY,market TEXT,horizon TEXT,name TEXT,kind TEXT,allocations INTEGER DEFAULT 0,reward_sum REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS campaigns(id TEXT PRIMARY KEY,market TEXT,horizon TEXT,snapshot TEXT,created TEXT,dev_start TEXT,dev_end TEXT,holdout_start TEXT,holdout_end TEXT,consumed_by TEXT,consumed_at TEXT,allocations INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS batches(id TEXT PRIMARY KEY,campaign TEXT,family TEXT,created TEXT,stage INTEGER DEFAULT 0,status TEXT DEFAULT 'open',reward REAL,allocation_kind TEXT);
CREATE TABLE IF NOT EXISTS candidates(id TEXT PRIMARY KEY,created TEXT,market TEXT,family TEXT,campaign TEXT,batch TEXT,parent TEXT,strategy TEXT,artifact TEXT,fingerprint TEXT,state TEXT DEFAULT 'Proposed',reason TEXT DEFAULT '',evaluation TEXT,review TEXT,trial INTEGER,UNIQUE(campaign,fingerprint));
CREATE TABLE IF NOT EXISTS evaluations(id TEXT PRIMARY KEY,candidate TEXT,snapshot TEXT,stage INTEGER,metrics TEXT,artifact TEXT,cache_key TEXT UNIQUE,created TEXT);
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,created TEXT,stage TEXT,kind TEXT,payload TEXT,status TEXT DEFAULT 'ready',attempts INTEGER DEFAULT 0,lease TEXT,updated TEXT,model TEXT,effort TEXT,prompt_version TEXT,usage TEXT,result TEXT,error TEXT,dedupe TEXT UNIQUE,failures INTEGER NOT NULL DEFAULT 0,retry_at TEXT);
CREATE TABLE IF NOT EXISTS ai_turns(thread_id TEXT PRIMARY KEY,job TEXT,session TEXT,model TEXT,effort TEXT,created TEXT,usage TEXT,status TEXT);
CREATE TABLE IF NOT EXISTS sources(id TEXT PRIMARY KEY,market TEXT,label TEXT,status TEXT,detail TEXT,updated TEXT,rows INTEGER DEFAULT 0,snapshot TEXT);
CREATE TABLE IF NOT EXISTS snapshots(id TEXT PRIMARY KEY,market TEXT,instrument TEXT,path TEXT,hash TEXT,created TEXT,start TEXT,end TEXT,rows INTEGER,metadata TEXT);
CREATE TABLE IF NOT EXISTS paper_strategies(candidate TEXT PRIMARY KEY,started TEXT,review_dates TEXT,next_review INTEGER DEFAULT 0,qualified_until TEXT,status TEXT,qualification TEXT,last_bar TEXT);
CREATE TABLE IF NOT EXISTS balances(market TEXT PRIMARY KEY,cash REAL NOT NULL,initial REAL NOT NULL);
CREATE TABLE IF NOT EXISTS positions(id TEXT PRIMARY KEY,candidate TEXT,market TEXT,instrument TEXT,quantity REAL,entry REAL,cost REAL,fee REAL,opened TEXT,event_id TEXT,due TEXT,order_key TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS trades(id TEXT PRIMARY KEY,candidate TEXT,market TEXT,instrument TEXT,quantity REAL,entry REAL,exit REAL,gross REAL,costs REAL,net REAL,opened TEXT,closed TEXT,event_id TEXT,evidence TEXT);
CREATE TABLE IF NOT EXISTS cash_pending(id TEXT PRIMARY KEY,market TEXT,amount REAL,release_at TEXT);
CREATE TABLE IF NOT EXISTS quotes(instrument TEXT PRIMARY KEY,market TEXT,bid REAL,ask REAL,bid_size REAL,ask_size REAL,source_at TEXT,arrived_at TEXT,executable INTEGER,metadata TEXT);
CREATE TABLE IF NOT EXISTS opportunities(id TEXT PRIMARY KEY,candidate TEXT,instrument TEXT,episode TEXT UNIQUE,created TEXT,expires TEXT,fields TEXT,active INTEGER);
CREATE TABLE IF NOT EXISTS notifications(episode TEXT PRIMARY KEY,opportunity TEXT,created TEXT,status TEXT,detail TEXT);
CREATE TABLE IF NOT EXISTS qualification_reviews(candidate TEXT,review_no INTEGER,scheduled TEXT,artifact TEXT,PRIMARY KEY(candidate,review_no));
CREATE TABLE IF NOT EXISTS source_registry(url TEXT PRIMARY KEY,created TEXT,status TEXT,detail TEXT,artifact TEXT);
CREATE TABLE IF NOT EXISTS proposals(id TEXT PRIMARY KEY,created TEXT,batch TEXT,campaign TEXT,family TEXT,artifact TEXT,content TEXT,fingerprint TEXT,trial INTEGER,status TEXT,reason TEXT,candidate TEXT,novelty TEXT,UNIQUE(campaign,fingerprint));
CREATE INDEX IF NOT EXISTS proposals_batch ON proposals(batch);
CREATE TABLE IF NOT EXISTS strategy_keys(campaign TEXT,fingerprint TEXT,candidate TEXT,PRIMARY KEY(campaign,fingerprint));
CREATE TABLE IF NOT EXISTS universe_instruments(market TEXT,instrument TEXT,provider_id TEXT,name TEXT,status TEXT,eligible INTEGER,metadata TEXT,first_seen TEXT,last_seen TEXT,catalog_artifact TEXT,last_attempt TEXT,last_collected TEXT,failures INTEGER DEFAULT 0,retry_at TEXT,PRIMARY KEY(market,instrument));
CREATE INDEX IF NOT EXISTS universe_rotation ON universe_instruments(market,eligible,last_attempt);
"""

class Store:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / "state.sqlite3"
        with self.connect() as con:
            con.executescript(SCHEMA)
            columns = {row[1] for row in con.execute('PRAGMA table_info(jobs)')}
            if 'failures' not in columns:
                con.execute('ALTER TABLE jobs ADD COLUMN failures INTEGER NOT NULL DEFAULT 0')
            if 'retry_at' not in columns:
                con.execute('ALTER TABLE jobs ADD COLUMN retry_at TEXT')
            old = con.execute("SELECT sql FROM sqlite_master WHERE name='trades'").fetchone()[0]
            if 'UNIQUE(candidate,opened,instrument)' in old:
                con.execute('ALTER TABLE trades RENAME TO trades_legacy_v0')
                definition = next(line for line in SCHEMA.splitlines() if line.startswith('CREATE TABLE IF NOT EXISTS trades('))
                con.execute(definition)
                con.execute('INSERT INTO trades SELECT * FROM trades_legacy_v0')
            con.execute("INSERT OR IGNORE INTO kv VALUES ('settings',?)", (encode(DEFAULTS),))
            settings = json.loads(con.execute("SELECT value FROM kv WHERE key='settings'").fetchone()[0])
            # Add controls without replacing saved routing, risk or operator choices.
            for field in ('exploration_level', 'independent_proposals', 'universe_mode'):
                settings.setdefault(field, DEFAULTS[field])
            con.execute("UPDATE kv SET value=? WHERE key='settings'", (encode(settings),))
            if not con.execute("SELECT 1 FROM kv WHERE key='strategy_keys_v1'").fetchone():
                from .exploration import canonical_strategy
                for candidate in con.execute("SELECT id,campaign,strategy FROM candidates WHERE strategy IS NOT NULL ORDER BY trial").fetchall():
                    con.execute("INSERT OR IGNORE INTO strategy_keys VALUES (?,?,?)", (candidate['campaign'], canonical_strategy(json.loads(candidate['strategy'])), candidate['id']))
                con.execute("INSERT INTO kv VALUES ('strategy_keys_v1','true')")
            con.execute("INSERT OR IGNORE INTO kv VALUES ('session',?)", (encode({"status": "idle", "reason": "Ready for setup", "id": uid("session_"), "started": None}),))
            for market, horizon, name, kind in FAMILIES:
                con.execute("INSERT OR IGNORE INTO families(id,market,horizon,name,kind) VALUES (?,?,?,?,?)", (market+"_"+kind, market, horizon, name, kind))
            for market in ("equities", "crypto", "predictions"):
                cash = DEFAULTS["capital"] / 3
                con.execute("INSERT OR IGNORE INTO balances VALUES (?,?,?)", (market,cash,cash))
    def connect(self):
        con = sqlite3.connect(self.path, timeout=10)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA busy_timeout=10000")
        return con
    @contextmanager
    def transaction(self):
        with self.connect() as con:
            con.execute("BEGIN IMMEDIATE")
            yield con
    def rows(self, sql, params=()):
        with self.connect() as con:
            return [dict(row) for row in con.execute(sql, params)]
    def one(self, sql, params=()):
        rows = self.rows(sql, params)
        return rows[0] if rows else None
    def execute(self, sql, params=()):
        with self.connect() as con:
            return con.execute(sql, params).rowcount
    def get(self, key, default=None):
        row = self.one("SELECT value FROM kv WHERE key=?", (key,))
        return json.loads(row["value"]) if row else deepcopy(default)
    def set(self, key, value):
        self.execute("INSERT INTO kv VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key,encode(value)))
    def event(self, kind, message, detail=None):
        self.execute("INSERT INTO events(created,kind,message,detail) VALUES (?,?,?,?)", (now(),kind,message,encode(detail or {})))
    def artifact(self, kind, content, parent=None, provenance=None):
        ident = uid("art_")
        self.execute("INSERT INTO artifacts VALUES (?,?,?,?,?,?,?)", (ident,now(),kind,parent,encode(content),digest(content),encode(provenance or {"producer":"deterministic","version":"1"})))
        return ident
    def enqueue(self, stage, kind, payload, dedupe):
        ident = uid("job_")
        self.execute("INSERT OR IGNORE INTO jobs(id,created,stage,kind,payload,updated,dedupe) VALUES (?,?,?,?,?,?,?)", (ident,now(),stage,kind,encode(payload),now(),dedupe))
        return self.one("SELECT id FROM jobs WHERE dedupe=?", (dedupe,))["id"]
    @staticmethod
    def next_trial(con):
        return con.execute("SELECT coalesce(max(trial),0)+1 FROM (SELECT trial FROM candidates UNION ALL SELECT trial FROM proposals)").fetchone()[0]
    def reserve(self):
        with self.transaction() as con:
            row = con.execute("SELECT * FROM jobs WHERE status='ready' OR (status='retry' AND (retry_at IS NULL OR retry_at<=?)) ORDER BY created LIMIT 1", (now(),)).fetchone()
            if not row:
                return None
            con.execute("UPDATE jobs SET status='running',lease=?,updated=?,attempts=attempts+1 WHERE id=?", (uid(),now(),row["id"]))
            return dict(row)
    def recover(self):
        self.execute("UPDATE jobs SET status='ready',lease=NULL,updated=? WHERE status='running'", (now(),))
        self.execute("UPDATE ai_turns SET status='interrupted_or_failed' WHERE status='running'")
        state = self.get("session")
        if state["status"] == "running":
            self.set("session", {**state,"status":"paused","reason":"Application restarted; Resume reconciles gaps"})
    def source(self, ident, market, label, status, detail, rows=0, snapshot=None):
        self.execute("INSERT INTO sources VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET status=excluded.status,detail=excluded.detail,updated=excluded.updated,rows=excluded.rows,snapshot=coalesce(excluded.snapshot,sources.snapshot)", (ident,market,label,status,detail,now(),rows,snapshot))
