# ShlumStreet

A local Windows research desk for small-account, hours-to-days alpha research across U.S. equities/ETFs, spot crypto and prediction markets. AI agents (through the OpenAI Codex app-server and your ChatGPT sign-in) propose strategy ideas; the application registers every idea as a trial, backtests it deterministically, has it reviewed in a fresh context, and paper-trades the survivors against live quotes. It only sends a desktop notification when a strategy has passed strict paper qualification and a fresh, affordable opportunity exists.

Python 3.12/FastAPI runs independently of the React browser interface. SQLite stores operations and evidence; Parquet/DuckDB stores frozen observations. **There is no live trading implementation**: the app never places an order anywhere. Nothing here is financial advice, and a qualified paper strategy can stop working.

## Requirements

- Windows 10 or 11 (start/stop scripts and desktop notifications use PowerShell)
- Python 3.12 (exactly; `py -3.12` must work, or a Codex-bundled 3.12 runtime is used if present)
- Node.js with npm, to build the frontend
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) using Linux containers, to run AI-generated strategy code in an isolated worker
- The OpenAI Codex CLI or desktop app, signed in with a ChatGPT account (`codex login status`). AI research runs against that subscription; there is no paid API fallback.
- Optional: Alpaca market-data API keys (U.S. equities) and a SEC `User-Agent` with your contact address (EDGAR filings). Kraken and Kalshi public data need no account.

## First setup

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Setup.ps1 -BuildWorker
```

This creates a project-local `.venv`, installs the Python package, builds the frontend, copies `.env.example` to `.env.local`, and builds the `shlumstreet-worker:1` Docker image. `scripts/Check.ps1` checks the Codex connection, the model catalog and the worker image without starting an AI turn.

Model discovery prefers an installed Codex desktop runtime over a separate npm CLI so an older CLI cannot hide newer account models. Set `SHLUM_CODEX_PATH` to force a specific executable. The setup probe and `/api/models` report the runtime used; model names and reasoning choices come directly from your account catalog.

## Configuration

Local configuration is **.env.local** (gitignored), created from `.env.example`:

| Variable | Purpose |
|---|---|
| `APCA_API_KEY_ID`, `APCA_API_SECRET_KEY` | Read-only Alpaca market data for U.S. equities/ETFs |
| `SEC_USER_AGENT` | Descriptive SEC EDGAR `User-Agent` including your contact address |
| `SHLUM_CODEX_PATH` | Optional Codex executable override |

Restart after changing this file. Secrets are not returned by the API or forwarded to model or experiment processes. To keep a separate paper account, set the `SHLUM_DATA_DIR` environment variable (default `var/`) before starting; it is read before `.env.local`. Everything else (models per stage, concurrency, capital, coverage, venues, notifications) is set in the **Settings** view.

## Run

Double-click **Start ShlumStreet.cmd**, or run:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Start.ps1
```

Open **http://127.0.0.1:8765**. Starting the server does not start research. Use **Start research**, or **Resume** for a saved session. Closing the browser leaves research running. The application binds only to loopback and protects write endpoints with a per-process local token.

**Stop** cancels owned AI turns, collectors and experiment workers and saves a checkpoint while keeping the interface available. **Stop ShlumStreet.cmd** (or `scripts/Stop.ps1`) also shuts down the interface and its owned process tree; `scripts/Stop.ps1 -KeepInterface` only stops research. A full application restart requires Resume. Quota exhaustion pauses quietly and never resumes automatically, including after the allowance resets.

## Use the five views

- **Opportunities:** currently actionable, paper-qualified episodes and a passive session log. Zero opportunities is a valid result.
- **Experiments:** registered trials, ancestors, rejections, development stages, reviews and immutable evidence. Click a strategy to inspect its record.
- **Paper Portfolio:** separate venue cash balances, open positions, partial fills, unsettled equity cash and scheduled qualification reviews.
- **Data Health:** discovered/collected universe counts, batch sizes, catalog status, source errors, missing credentials, modeled delays, snapshots, timestamps and dependency status.
- **Settings:** independent model and reasoning selectors for source research, hypothesis generation, coding/repair, independent review and explanations. Choices come from the live Codex app-server catalog. The project default is inherited unless overridden. Active jobs retain resolved choices; unavailable choices wait. Also configure concurrency, capital, coverage, sources, venue eligibility and notification preferences.

Financial defaults are $5,000, split equally among three venue balances, with a maximum funded position of 10% of total capital. Capital/risk settings freeze after the first registered trial; a different account experiment should use a separate `SHLUM_DATA_DIR`. Coverage limits constrain current observations, not lifetime trials. The app never orders anything at a venue. Venue eligibility is an explicit operator setting used only by alert gates.

**Instrument universe** defaults to **All eligible instruments** for both equities and crypto. Alpaca's active, tradable U.S. stock/ETF catalog and Kraken's online USD spot-crypto catalog replace the old fixed seed lists. Catalogs refresh daily while research runs. Each collection cycle takes a saved, rotating batch: up to 100 equities and 20 crypto pairs by default. These are collection workload limits, not limits on the total instruments the application can research. Settings also offers **Only my list** and retains the previous lists for that option.

Within a batch, a failed instrument records its error and retry time while other instruments continue. Stop/Resume retains unfinished batch members. Paper instruments receive priority slots, with slots still reserved for broader discovery. A large paper queue can require rotation too; existing freshness and execution gates continue to block stale opportunities. Catalog membership and provider identities are frozen with research data; a reused ticker cannot splice a new listing into an old strategy's history. Alpaca discovery waits for configured credentials while public crypto discovery remains available. The approach remains funded, long-only, hours-to-days research on the supported venues.

## Research behavior

Two AI jobs may run concurrently by default. There are no daily call/candidate/cycle limits and no maximum healthy job duration. A Codex turn with no progress for 15 minutes is interrupted; experiment workers have a configurable response-inactivity watchdog. Docker imposes CPU, memory and process limits. Free disk space below 2 GB pauses the session. Transient jobs retry; failures and replacements remain in history. Unsupported/new-account/payment sources remain visible as blocked while other work proceeds.

Transient job failures retry after 30 and 60 seconds; Stop, unavailable models and quota pauses do not count as failures. Pending retries keep their batch open. Interrupted jobs retain their resolved model and reasoning, and saved model output can finish processing without another AI call. An explicit model-setting change can reroute a waiting job; that change is recorded, and active turns remain unchanged. Blocked work keeps its reservation without spawning duplicates. The scheduler can continue with numerical searches when Docker or an AI research mode is unavailable, and rotates through other ready instruments.

The scheduler rotates ready markets and campaigns and uses UCB1 among research families. **Settings → Experiment exploration** controls new-direction allocation: Focused targets 20%, Balanced (the default) 40%, and Aggressive 50%. Every fifth slot remains reserved in all three modes. These are targets among ready allocations; blocked AI work can fall back to numerical searches. Changes affect new batches; reserved batches keep their policy and research memory. Each family is a lineage; repaired or development-derived candidates retain their parent. Allocation rewards freeze from reviewed **development** evidence. Holdout and paper results do not feed that campaign's optimization.

New directions use an open mechanism lineage for each market. Ideas specify a falsifiable mechanism, entry/exit rules, required inputs, and a material difference from earlier attempts. With **two independent proposal contexts** enabled (the default), two separate source/hypothesis branches each propose up to four ideas; neither sees its sibling's output. This adds AI calls but retains the eight-candidate batch limit and configured concurrency. Both branches use the selected per-stage models. There is no simulated temperature control.

Custom mechanisms go to the selected coding model for isolated Python implementation. Currently that interface supplies only completed OHLCV history and strategy state. Ideas needing books, news, filings, peers or other unsupported inputs remain **blocked data** in **Experiments → Proposal research**. They are preserved for later research, not silently replaced with proxy signals. Preset strategies can use their existing supported auxiliary-data adapters. Docker must be available before custom coding proceeds; no host execution fallback is added.

Research memory supplies a bounded set of nearby previous definitions and development feedback, without holdout or paper outcomes. Exact proposal identities are checked across the campaign; Python syntax normalization additionally catches implementation repeats differing only in comments or formatting. Parameter/text similarity flags nearby attempts for an explicit difference explanation; it cannot prove semantic originality. New rejected and data-blocked hypotheses reserve trial numbers, so broader exploration cannot evade selection accounting. First implementation keeps its proposal's trial; a repair receives a new one. Finalist reruns and fresh campaigns remain intentional repetitions, with consumed holdouts still protected.

Candidates are registered before evaluation. An up-to-eight-candidate batch narrows through **8 → 4 → 2 → 1**, with broader chronological development windows and increasing cost/liquidity stress. There need not be a winner. Exact repeats reuse recorded evaluations; identical trade paths are flagged. A finalist must reproduce its deterministic metrics and pass a reviewer in a new Codex context. The final chronological sample is then consumed once. Subsequent campaigns for that instrument/horizon require observations after the consumed sample. A repaired strategy is a new trial, not an overwritten result.

The application calculates fills and all canonical results. Generated Python only supplies a long-only target from observations already available at the decision time. It executes inside Docker with no network, credentials or full-data mount, a read-only filesystem, an unprivileged user and fixed resource limits. The image identity and source hash are recorded. There is no host-execution fallback.

## Strict qualification and alerts

Paper qualification requires a frozen, reviewed strategy; at least **30 calendar days and 100 fully completed position episodes**; positive P&L at doubled transaction costs; and a positive adjusted lower confidence bound. Partial exits are consolidated into a single completed trade. Review dates start at day 30 and recur weekly under a pre-registered rule. Shared dates and settlement events are merged into dependence groups. Alpha spending covers the global registered trial number and repeated review number.

Reviews run against their registered cutoff even when fresh quotes or market data are unavailable; missing evidence blocks qualification. Alert edge estimates use only the last completed qualification review's trades, with the current quote used to recheck execution costs and the current signal used to size the opportunity. Later trades enter the next scheduled review.

The implemented bound is a conservative bounded empirical-Bernstein lower bound on grouped mean doubled-cost P&L in risk units, capping upside only. It can require far more than the minimum days/trades. A downside-bound violation fails qualification. Independent-group assumptions remain a reviewer responsibility; the statistical procedure cannot prove market stationarity.

Windows receives a notification only when qualification remains valid, the current frozen trigger is present, cost-adjusted expected dollars and the uncertainty gate are positive, and capital, size, liquidity, venue and fresh executable quote gates pass. Opportunity episodes and notification reservations are persistent. Dispatch is at-most-once: a Windows delivery failure is logged and is not retried into a possible duplicate. Explanations are optional AI summaries after deterministic eligibility; they cannot create eligibility.

No desktop notifications are sent for progress, setup errors, quota exhaustion, rejected experiments, promising backtests or nothing found. Discovery does not stop the loop. Windows notification delivery itself requires a qualifying event; the build smoke does not send a pretend alpha alert.

## Data and practical limits

- Alpaca SIP history uses an explicit 15-minute availability delay. A current SIP quote is attempted only using existing entitlements. IEX fallback is labeled venue-specific and cannot pass the execution-alert gate. Raw-price histories with missing or unreconciled corporate actions cannot advance; this release blocks such windows rather than claiming fully adjusted point-in-time equity accounting.
- Kraken's REST history is limited; the unfinished candle is excluded. Put an official **240-minute OHLCVT CSV** in `var/imports/` and import it through `POST /api/data/import-kraken` with `filename` and a discovered eligible `pair`. The import preserves its file hash and merges it into a new snapshot. Current entry-tier costs are conservative historical scenarios, not claims about historical account fees.
- Kalshi starts from non-combination series, ranks coverage by observed volume, records even one-sided books, preserves definitions and settlement archives, and collects pre-settlement calibration examples. Calibration labels with no provider settlement timestamp become available only when collected. Related-contract signals require compatible structured strikes within the same settlement event. A lack of suitable evidence produces zero signals. Generic fee assumptions do not qualify: series fee metadata and explicit fee-schedule verification must pass. Configure `prediction_fee_rate` / `prediction_fee_verified` through the Settings API only after checking the relevant current schedule.
- Prediction definitions can freeze a rolling contract universe: same series/strike type, highest observed 24-hour volume, enough time remaining for the registered holding period, one position at a time. Historical evidence still has to substantiate that scope; a single short-lived contract may not provide enough development/holdout observations. Many prediction campaigns will remain warming or be rejected.
- Public-source discovery only fetches vetted public HTTPS domains with time/size/rate limits. Unknown domains are recorded as blocked; retrieved content cannot become application instructions or execute on the host. PDF bytes are retained as evidence, but arbitrary discovered PDFs are not automatically converted into validated quantitative datasets.
- Sleep, outages and missing books create explicit gaps. Paper execution occurs only on observed current quotes; the app never invents fills during downtime. Present-day discovered universes are labeled for survivorship limitations; discovery today does not establish historical availability or individual venue eligibility.

## Evidence and developer commands

Operational state: `var/state.sqlite3`. Immutable datasets: `var/snapshots/`. Downloaded sources: `var/sources/`. Worker sources: `var/workers/`. Private configuration: `.env.local`. Build verification uses a separate `var/verification/` store. Back up the whole `var` directory while the server is stopped.

`GET /api/universe/{market}?offset=0&limit=100` exposes the instrument inventory and coverage summary for `equities` or `crypto`; pages are capped at 200 records. The Data Health view shows the latest 200 source statuses so a large universe does not overload the interface.

```powershell
.\.venv\Scripts\python.exe -m pytest -q
npm.cmd --prefix frontend run build
.\.venv\Scripts\python.exe scripts/smoke.py           # one real Codex turn + small public data samples
.\.venv\Scripts\python.exe scripts/smoke.py --data-only # public data only, no inference
```

The tests are intentionally narrow: accounting/look-ahead, qualification grouping, orchestration scenarios with a fake provider, universe discovery, and the notification policy. They make no AI calls. Local API documentation is at `/api/docs`.

See [docs/RESEARCH.md](docs/RESEARCH.md) for the research design, sources, evidence rules and remaining research limitations.

## Disclaimer

ShlumStreet is a research tool. It is not affiliated with OpenAI, Alpaca, Kraken, Kalshi or the SEC. Paper results, backtests and alerts are not trading advice, and you are responsible for checking venue eligibility, fees and rules before acting on anything it shows.

## License

MIT. See [LICENSE](LICENSE).
