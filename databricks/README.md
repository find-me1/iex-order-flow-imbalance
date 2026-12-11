# Phase 3: Medallion workflow on Databricks

This folder holds the Phase 3 implementation of the order-flow imbalance project
on Databricks Free Edition (serverless compute, Unity Catalog, Delta tables). Each
stage has its own folder with a README, an exported notebook (`.py`) and run
instructions. The data is the one trading day used since Phase 2 (Sep 11, 2026, five
ETFs: SPY, QQQ, IWM, EMB, VCSH).

## Data flow

```
IEX DEEP parquet parts (79 files, parsed in Phase 2)
  01 bronze   bronze_deep_messages
  02 silver   silver_messages, silver_book_raw, silver_book_states
  03 gold     gold_ofi_windows, gold_trades_base, gold_trades
  04 secondary data   ref_symbols, ref_events, gold_event_minutes
  05 modeling   model_uc1_ols, model_uc2_data, model_uc2_results (+ 30 MLflow runs)
  06 ai_query   ai_symbol_facts, ai_symbol_briefs
  07 use cases   uc1_summary, uc2_summary, uc3_summary
  08 dashboard   "IEX Order Flow Results"
```

All tables are in `workspace.default`.

## Stages

| Folder                                                     | What it does                                                                                                                                            | Checked against                                                       |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| [`01_bronze_ingest`](01_bronze_ingest)                     | Loads the 79 parsed Parquet parts as a Delta table and records each row's source file and position                                                      | 7,867,434 rows, same as the Phase 2 parser                            |
| [`02_silver_clean`](02_silver_clean)                       | Removes 6 duplicate rows, labels sessions and usable trades, rebuilds the order book and computes order-flow imbalance (OFI)                            | 39,096 trades, 26,312 usable, 7,451,501 book states                   |
| [`03_gold_build`](03_gold_build)                           | Builds the 1 s, 10 s and 1 min OFI windows and one row per usable trade with features from before the trade                                             | Window counts and hit rates match Phase 2                             |
| [`04_secondary_data`](04_secondary_data)                   | Adds hand-entered reference tables (what each ETF is, scheduled events) and per-minute activity around the 8:30 AM ET CPI release                       | Every usable trade joins to a symbol (26,312 of 26,312)               |
| [`05_modeling`](05_modeling)                               | Use case 1 least-squares fits; use case 2 baselines, logistic regression and gradient boosting with three feature sets, a leakage check, 30 MLflow runs | Slopes close to the Phase 2 Theil-Sen values                          |
| [`06_ai_query`](06_ai_query)                               | Uses `ai_query()` to write a short briefing per symbol from the computed results, then checks the output                                                | All 5 evidence ratings match the rule, all numbers traced to the data |
| [`07_use_cases`](07_use_cases)                             | Presents three use cases (price impact, next-trade direction, CPI release) as summary tables with rule-based findings                                   | Ratings equal stage 06                                                |
| [`08_dashboard_results_story`](08_dashboard_results_story) | The dashboard and results story                                                                                                                         | Notebook output matches the four dashboard datasets                   |

## Where each Phase 3 requirement is covered

| Requirement                                                       | Where            |
| ----------------------------------------------------------------- | ---------------- |
| Medallion workflow (bronze, silver, gold)                         | stages 01 to 03  |
| Secondary dataset                                                 | stage 04         |
| Machine learning with several attempts, evaluation and comparison | stage 05         |
| Meaningful `ai_query()` use                                       | stage 06         |
| At least two use cases                                            | stage 07 (three) |
| Dashboard and results story                                       | stage 08         |

## Main results

- Over the same second, order flow explains a large share of IWM's price change
  (r2 0.39) and a moderate share for SPY and QQQ (0.14 and 0.12). SPY moves about
  2.3 cents per 1000 shares of net flow.
- Order flow does not help predict the next trade. No model beat "same as the last
  trade" on accuracy for any symbol. Adding order flow raises AUC slightly for IWM and
  QQQ only.
- Quote activity jumped at the 8:30 AM ET CPI release for SPY (about 305 to 1646
  updates per minute) and EMB (about 17 times), and QQQ and IWM show a one-minute burst.
  This coincides with the release and does not show it caused the move.

## Choices and changes from the plan

- **scikit-learn instead of Spark MLlib** in stage 05. The modeling data is small
  (about 21,600 trades with a direction), so scikit-learn was simpler and enough. Spark
  does the heavy work in stages 01 to 03.
- **One trading day only.** Phase 2 parsed one day (the 11.6 GB file took about 10
  hours to parse), so models are tested on the last 30% of the same day and all
  findings describe that day.
- **Hosted model for `ai_query()`:** `system.ai.gpt-oss-120b`, called once per symbol.

## Running it

1. Create a Unity Catalog volume `workspace.default.iex` and upload the 79 Parquet
   parts to `bronze_20260911/` (stage 01 explains this).
2. Import each stage's `.py` file (Workspace, then Import), attach serverless compute
   and run the stages in order, 01 to 08. Every stage lists what to run first.
3. Each stage overwrites its own tables, so it is safe to run again. In stage 02, keep
   the `DROP TABLE` line before the save, because Delta rejects an overwrite when the
   columns change.
4. If more than one person works in the workspace, run the stages from the account that
   owns the tables. A table re-created from another account is owned by that account,
   and the dashboard depends on read access to the tables behind it.

## Limitations

- One day, one event, five symbols. EMB and VCSH have too few trades for firm
  conclusions.
- Trade direction is inferred, because IEX does not report who initiated a trade.
- The `ai_query()` briefings are checked for invented numbers but not for tone. Their
  wording can be more positive than the evidence, so read them next to the rating.
