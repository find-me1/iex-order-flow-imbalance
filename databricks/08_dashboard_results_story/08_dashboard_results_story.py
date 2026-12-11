# Databricks notebook source
# Stage 08: the SQL behind each part of the dashboard "IEX Order Flow Results".
# Each query is one dataset of the dashboard. Running this cell shows the same
# tables the charts are drawn from, so the dashboard can be rebuilt from the repo.
# Inputs: uc1_summary, uc2_summary, gold_event_minutes, ai_symbol_briefs
# (stages 06 and 07). Nothing is written by this notebook.

queries = {}

# Chart 1: share of price change explained by order flow, by window (use case 1)
queries["uc1_price_impact"] = """
SELECT CASE WHEN n_usable_trades < 2000
            THEN concat(symbol, ' (thin data)')
            ELSE symbol END AS symbol,
       ROUND(r2_1s, 3)  AS `1 second`,
       ROUND(r2_10s, 3) AS `10 seconds`,
       ROUND(r2_1m, 3)  AS `1 minute`,
       ROUND(cents_per_1000_sh_1s, 2) AS cents_per_1000_shares,
       share_explained
FROM workspace.default.uc1_summary
ORDER BY r2_1s DESC
"""

# Chart 2: next-trade accuracy, "same as last trade" against a model (use case 2)
queries["uc2_next_trade"] = """
SELECT CASE WHEN n_test < 300
            THEN concat(symbol, ' (few trades)')
            ELSE symbol END AS symbol,
       ROUND(acc_last_trade_rule, 3) AS `Same as last trade`,
       ROUND(acc_with_order_flow, 3) AS `Model with order flow`,
       n_test,
       evidence
FROM workspace.default.uc2_summary
ORDER BY n_test DESC
"""

# Chart 3: quote updates per minute around the 8:30 AM ET CPI release (use case 3)
queries["uc3_quote_minutes"] = """
SELECT s.symbol,
       mm.minute_vs_release,
       COALESCE(e.n_quotes, 0) AS quote_updates
FROM (SELECT DISTINCT symbol FROM workspace.default.gold_event_minutes) s
CROSS JOIN (SELECT explode(sequence(-30, 30)) AS minute_vs_release) mm
LEFT JOIN workspace.default.gold_event_minutes e
       ON e.symbol = s.symbol AND e.minutes_from_cpi = mm.minute_vs_release
ORDER BY s.symbol, mm.minute_vs_release
"""

# Table: briefings written by ai_query (stage 06)
queries["ai_briefs"] = """
SELECT symbol,
       rule_evidence AS `Evidence`,
       ai_brief      AS `Briefing written by ai_query`,
       ai_caveat     AS `Caveat`,
       CASE WHEN numbers_ok THEN 'yes' ELSE 'no' END AS `Numbers verified`
FROM workspace.default.ai_symbol_briefs
ORDER BY CASE symbol WHEN 'SPY' THEN 1 WHEN 'IWM' THEN 2 WHEN 'QQQ' THEN 3
                     WHEN 'EMB' THEN 4 ELSE 5 END
"""

for name, q in queries.items():
    print(f"--- dataset: {name}")
    display(spark.sql(q))