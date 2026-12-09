# Research design and sources

## AgonAlpha assessment

[AgonAlpha, arXiv:2608.11250](https://arxiv.org/pdf/2608.11250) is useful as an orchestration design: preserved research artifacts, parent-child candidate history, proposal/review separation, staged allocation of evaluation effort, and independent re-execution. Those ideas are implemented in `research.py`, `store.py` and the dedicated review stage.

Its reported historical results are not evidence that a small long-only account can reproduce the returns. ShlumStreet does not import a reported Sharpe ratio as an opportunity, copy institutional long-short assumptions into a cash account, or treat a reviewer model's enthusiasm as a canonical result. It uses its own accounting, restricted worker execution, holdout consumption and forward qualification. The upstream project's orchestration code is not a dependency.

## Evidence contracts

An immutable artifact records content and its SHA-256 hash, parent, producer/version, and model/effort/prompt-version/usage when AI-produced. SQLite triggers reject artifact updates and deletes. Operational candidate states can change, but the associated evidence is append-only. Snapshot Parquet bytes are hashed and verified before evaluation.

Hypotheses and changes are counted as trials, including rejections. A development campaign freezes its data range and cost/settings context. Review gets the frozen development bundle, all development stages and a deterministic rerun assertion, without final holdout results. Holdout claims are transactional and cannot be assigned to a second candidate. No final-sample result becomes a UCB reward.

Exploration controls change proposal allocation and context, not sampling temperature or eligibility. New-direction hypotheses have a separate open-mechanism lineage and a structured mechanism/input/rule/novelty contract. Optional independent branches freeze the same prior-research snapshot before either produces an idea, with different research lenses. Prompts and their version are saved on first dispatch, and retries reuse them. Reviewed development metrics and development rejection reasons may enter memory; candidate final state, holdout metrics/rejections and paper qualification results do not.

Proposal records reserve a global trial number before coding, including missing-input and novelty rejections. Their first implementations retain that reservation; changed implementations from repairs receive new trial numbers. Exact rule identities are unique within a campaign. Canonical strategy identities normalize numerical parameters and Python syntax while retaining executable distinctions, literal values, docstrings, worker image and instrument identity. Cross-campaign evaluation still requires fresh chronological evidence; apparent text similarity is only a hint, not proof that two algorithms are equivalent or an idea is new to the market.

Execution uses positive long-only quantities, explicit venue cash, spread/fee costs, minimum order sizes, limited participation and partial fills. Equity cash release is conservatively delayed through the next US banking/market business day. Prediction settlement is based on the provider's finalized yes/no result. Corporate actions that cannot be reconciled block stock advancement.

Forward confidence uses summable error allocation:

`alpha = 0.05 / [trial_number × (trial_number + 1) × review_number × (review_number + 1)]`.

This controls the allocated error budget across indefinite registered trials and reviews under the bound's independence/boundedness assumptions. All trades sharing a date or event are connected into groups. Minimum duration and trade-count requirements are necessary, not sufficient. No strategy is represented as genuinely profitable before those gates and current execution checks pass.

## Provider references

- [Codex app-server](https://learn.chatgpt.com/docs/app-server): stdio initialization, account/model catalog, turns, usage events and cancellation. Installed CLI schemas were generated locally into `var/protocol` and checked against the actual connection.
- [Alpaca market-data FAQ](https://docs.alpaca.markets/us/docs/market-data-faq): consolidated history delay and feed entitlements.
- [Alpaca asset catalog](https://docs.alpaca.markets/us/v1.4.2/reference/get-v2-assets-1): discovery requests active `us_equity` assets and locally requires `tradable`. It imposes no fixed symbol shortlist.
- [SEC developer resources](https://www.sec.gov/about/developer-resources): public EDGAR data and request identification.
- [SEC T+1 announcement](https://www.sec.gov/newsroom/press-releases/2024-62): settlement timing.
- [Kraken OHLC](https://docs.kraken.com/api-reference/market-data/get-ohlc-data): limited history and the unfinished final candle.
- [Kraken asset pairs](https://docs.kraken.com/api-reference/market-data/get-tradable-asset-pairs): discovery requests `aclass_base=currency`, requires USD quote and online status, and excludes fiat bases, dark-pool aliases and tokenized stock assets. Provider IDs, precision and minimums are retained. Fee arrays may be empty.
- [Kraken fee schedule](https://www.kraken.com/features/fee-schedule): the 0.80% entry-tier spot taker scenario verified on 2026-09-25; the collector attempts periodic refresh and validity expires after 30 days without verification.
- [Kalshi public market data](https://docs.kalshi.com/getting_started/quick_start_market_data), [order books](https://docs.kalshi.com/getting_started/orderbook_responses), and [fee schedule](https://kalshi.com/regulatory/fee-schedule): YES/NO bid complements, contract rules and series-dependent costs.

## Initial research constraints

Automatic discovery targets all eligible instruments within these providers and the existing trading approach. Catalog refreshes are recorded as immutable artifacts; current operational membership and least-recently-attempted collection progress are durable. New listings enter the rotation, removed listings stop receiving new research allocations, and failed symbols back off individually. Existing trials retain their frozen inputs. Provider identity changes create separate histories and campaigns and block an old paper strategy from acting on the replacement listing. Broader coverage does not lower evidence, cost, liquidity, capital or notification thresholds. Current membership cannot reconstruct delisted history, and provider research eligibility does not establish the user's geographic or account access.

No historical order-book reconstruction is implied by candles. Public current universes can omit delisted instruments. Calibration can be sparse, and contract relations require compatible rules. Review can reject these limitations rather than producing a survivor. Even a qualified paper strategy can stop working; the application records a dated, conditional evidence claim and an expiring quote-based opportunity, not a guaranteed profit.
