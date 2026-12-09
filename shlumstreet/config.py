from pathlib import Path
import os

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("SHLUM_DATA_DIR", ROOT / "var")).resolve()
STAGES = ("source", "hypothesis", "coding", "review", "explanation")
PROMPT_VERSION = "2026-09-25.exploration-1"
EXPLORATION_SLOTS = {"focused": (5, 10), "balanced": (3, 5, 7, 10), "aggressive": (2, 4, 5, 8, 10)}
DEFAULTS = {
    "capital": 5000.0, "max_position_fraction": 0.10, "concurrency": 2,
    "coverage": {"equities": 100, "crypto": 20, "predictions": 100},
    "universe_mode": {"equities": "all", "crypto": "all"},
    "models": {stage: {"model": None, "effort": None} for stage in STAGES},
    "project_default": {"model": None, "effort": None},
    "exploration_level": "balanced", "independent_proposals": True,
    "equities": ["SPY", "QQQ", "IWM", "DIA", "AAPL", "MSFT", "NVDA", "AMZN"],
    "crypto": ["XBTUSD", "ETHUSD", "SOLUSD", "XRPUSD", "ADAUSD"],
    "prediction_series": [], "venue_eligible": {"equities": False, "crypto": False, "predictions": False},
    "monthly_cost_ceiling": 50, "recurring_cost_usd": 0,
    "min_net_edge_usd": 1.0, "max_quote_age_seconds": 15,
    "worker_memory_mb": 512, "worker_cpus": 1.0, "worker_idle_seconds": 180,
    "collector_interval_seconds": 60, "research_interval_seconds": 15,
    "prediction_fee_rate": 0.07, "prediction_fee_verified": False,
    "stock_fee_bps": 1.0, "stock_spread_bps": 5.0, "crypto_slippage_bps": 10.0,
    "notifications_enabled": True,
}
FAMILIES = [
    ("equities", "1h", "Intraday momentum", "momentum"),
    ("equities", "1h", "Unusual-move reversal", "reversal"),
    ("equities", "1d", "Filing-event drift", "filing_drift"),
    ("crypto", "4h", "Four-hour momentum", "momentum"),
    ("crypto", "4h", "Four-hour reversal", "reversal"),
    ("crypto", "4h", "Lead-lag relationships", "lead_lag"),
    ("predictions", "1h", "Related-contract consistency", "related_contract"),
    ("predictions", "1d", "Probability calibration", "calibration"),
    ("equities", "1h", "Open mechanism research", "custom"),
    ("crypto", "4h", "Open mechanism research", "custom"),
    ("predictions", "1h", "Open mechanism research", "custom"),
]
