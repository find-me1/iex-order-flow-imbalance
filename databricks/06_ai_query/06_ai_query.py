# Databricks notebook source
from pyspark.sql import functions as F

ref = spark.table("workspace.default.ref_symbols")

trades = (spark.table("workspace.default.gold_trades").groupBy("symbol")
          .agg(F.count("*").alias("usable_trades"),
               F.count(F.when(F.col("dir") != 0, 1)).alias("trades_with_direction")))

# use case 1: share of price change explained by OFI, per window size
uc1 = (spark.table("workspace.default.model_uc1_ols")
       .groupBy("symbol").pivot("window", ["1s", "10s", "1m"]).agg(F.first("r2"))
       .withColumnRenamed("1s", "r2_1s").withColumnRenamed("10s", "r2_10s")
       .withColumnRenamed("1m", "r2_1m"))

# use case 2: best AUC of the two models for each feature set
uc2 = (spark.table("workspace.default.model_uc2_results")
       .withColumn("best_auc", F.greatest("auc_lr", "auc_gb"))
       .groupBy("symbol")
       .agg(F.first("n_test").alias("n_test"),
            F.first("base_last").alias("last_trade_accuracy"),
            F.max(F.when(F.col("features") == "A_last_trade", F.col("best_auc"))).alias("auc_last_trade_only"),
            F.max(F.when(F.col("features") == "B_order_flow", F.col("best_auc"))).alias("auc_order_flow_only"),
            F.max(F.when(F.col("features") == "C_both", F.col("best_auc"))).alias("auc_both")))

# secondary data: quote updates per minute at the CPI release vs. before it
# (minutes with no messages count as 0)
em = spark.table("workspace.default.gold_event_minutes")
cpi = (em.groupBy("symbol")
         .agg((F.sum(F.when(F.col("minutes_from_cpi").between(0, 4), F.col("n_quotes")).otherwise(0)) / 5).alias("q_release"),
              (F.sum(F.when(F.col("minutes_from_cpi").between(-30, -6), F.col("n_quotes")).otherwise(0)) / 25).alias("q_before"))
         .withColumn("cpi_quote_multiple",
                     F.when(F.col("q_before") >= 1, F.round(F.col("q_release") / F.col("q_before"), 1)))
         .withColumn("quotes_per_min_at_release", F.round("q_release", 1))
         .withColumn("quotes_per_min_before", F.round("q_before", 1))
         .select("symbol", "quotes_per_min_before", "quotes_per_min_at_release", "cpi_quote_multiple"))

facts = (ref.join(trades, "symbol").join(uc1, "symbol").join(uc2, "symbol").join(cpi, "symbol")
            .withColumn("auc_last_trade_only", F.round("auc_last_trade_only", 3))
            .withColumn("auc_order_flow_only", F.round("auc_order_flow_only", 3))
            .withColumn("auc_both", F.round("auc_both", 3))
            .withColumn("last_trade_accuracy", F.round("last_trade_accuracy", 3))
            .withColumn("r2_1s", F.round("r2_1s", 3)).withColumn("r2_10s", F.round("r2_10s", 3))
            .withColumn("r2_1m", F.round("r2_1m", 3)))

spark.sql("DROP TABLE IF EXISTS workspace.default.ai_symbol_facts")
facts.write.saveAsTable("workspace.default.ai_symbol_facts")

(spark.table("workspace.default.ai_symbol_facts")
      .select("symbol", "quotes_per_min_before", "quotes_per_min_at_release", "cpi_quote_multiple")
      .orderBy("symbol").show())

# COMMAND ----------

from pyspark.sql import functions as F

template = """You are writing a short note for a market microstructure project report. Use ONLY the facts below. Copy numbers exactly as written; do not convert, round or add numbers.

Facts about %s (%s; %s; %s) for one trading day, Sep 11 2026:
- Usable trades: %s, of which %s have a clear buy or sell direction.
- Use case 1 (does order-flow imbalance explain the price change in the same window?): the share of price change explained (r2) is %s for 1-second windows, %s for 10-second windows and %s for 1-minute windows.
- Use case 2 (predicting whether the next trade is a buy or a sell), on %s test trades: guessing "same direction as the last trade" is right %s of the time. AUC (0.5 = chance) is %s using only the last trade, %s using only order flow and %s using both.
- CPI release at 8:30 AM ET: quote updates per minute were %s before the release and %s in the five minutes after it. Multiple: %s.

Reply with exactly three lines, each on a single line, no markdown:
EVIDENCE: one word. Write insufficient if there are fewer than 300 test trades. Otherwise write weak if using both gives an AUC at least 0.02 higher than using only the last trade, or order flow alone has an AUC of at least 0.60. Otherwise write none.
BRIEF: two or three plain sentences for a presentation slide covering use case 1, use case 2 and the CPI reaction.
CAVEAT: one sentence on the main reason to be careful with these numbers."""

cols = ["symbol", "name", "asset_class", "segment", "usable_trades", "trades_with_direction",
        "r2_1s", "r2_10s", "r2_1m", "n_test", "last_trade_accuracy",
        "auc_last_trade_only", "auc_order_flow_only", "auc_both",
        "quotes_per_min_before", "quotes_per_min_at_release"]
args = [F.col(c) for c in cols]
args.append(F.coalesce(F.col("cpi_quote_multiple").cast("string"),
                       F.lit("not defined, because there were almost no quote updates before the release")))

f = spark.table("workspace.default.ai_symbol_facts")
df = (f.withColumn("prompt", F.format_string(template, *args))
       .withColumn("raw_response", F.expr("ai_query('system.ai.gpt-oss-120b', prompt)")))

num = "'[0-9]+([.][0-9]+)?'"
out = (df
  .withColumn("ai_evidence", F.lower(F.regexp_extract("raw_response", r"(?im)^\W*EVIDENCE\W*(\w+)", 1)))
  .withColumn("ai_brief",    F.regexp_extract("raw_response", r"(?im)^\W*BRIEF\W*(.+)$", 1))
  .withColumn("ai_caveat",   F.regexp_extract("raw_response", r"(?im)^\W*CAVEAT\W*(.+)$", 1))
  .withColumn("rule_evidence",
      F.when(F.col("n_test") < 300, "insufficient")
       .when((F.col("auc_both") - F.col("auc_last_trade_only") >= 0.02)
             | (F.col("auc_order_flow_only") >= 0.6), "weak")
       .otherwise("none"))
  .withColumn("agree", F.col("ai_evidence") == F.col("rule_evidence"))
  .withColumn("unsupported_numbers", F.expr(
      f"array_except(regexp_extract_all(concat(ai_brief, ' ', ai_caveat), {num}, 0), "
      f"regexp_extract_all(prompt, {num}, 0))"))
  .withColumn("numbers_ok", F.size("unsupported_numbers") == 0))

spark.sql("DROP TABLE IF EXISTS workspace.default.ai_symbol_briefs")
out.write.saveAsTable("workspace.default.ai_symbol_briefs")

b = spark.table("workspace.default.ai_symbol_briefs")
b.select("symbol", "ai_evidence", "rule_evidence", "agree", "numbers_ok").orderBy("symbol").show()
b.select("symbol", "ai_brief", "ai_caveat").orderBy("symbol").show(truncate=False, vertical=True)

# COMMAND ----------

from pyspark.sql import functions as F

# keep the first run for the write-up (only if it exists and was not saved yet)
if (spark.catalog.tableExists("workspace.default.ai_symbol_briefs")
        and not spark.catalog.tableExists("workspace.default.ai_symbol_briefs_v1")):
    spark.sql("""CREATE TABLE workspace.default.ai_symbol_briefs_v1 AS
                 SELECT * FROM workspace.default.ai_symbol_briefs""")

template = """You are writing a short note for a market microstructure project report. Use ONLY the facts below. Copy every number exactly as written in the facts: write 0.73, never a percentage such as 73 percent, and never add commas to numbers. Do not round or add numbers.

Facts about %s (%s; %s; %s) for one trading day, Sep 11 2026:
- Usable trades: %s, of which %s have a clear buy or sell direction.
- Use case 1 (does order-flow imbalance explain the price change in the same window?): the share of price change explained (r2) is %s for 1-second windows, %s for 10-second windows and %s for 1-minute windows.
- Use case 2 (predicting whether the next trade is a buy or a sell), on %s test trades: guessing "same direction as the last trade" is right %s of the time. AUC (0.5 = chance) is %s using only the last trade, %s using only order flow and %s using both.
- CPI release at 8:30 AM ET: quote updates per minute were %s before the release and %s in the five minutes after it. Multiple: %s.

Reply with exactly three lines, each on a single line, no markdown:
EVIDENCE: one word. Write insufficient if there are fewer than 300 test trades. Otherwise write weak if using both gives an AUC at least 0.02 higher than using only the last trade, or order flow alone has an AUC of at least 0.60. Otherwise write none.
BRIEF: two or three plain sentences for a presentation slide: whether order-flow imbalance explains the price change (use case 1), whether order flow adds anything beyond the last trade for predicting the next trade (use case 2), and what happened to quote activity around the CPI release. Say the activity coincided with the release; never say the release caused it.
CAVEAT: one sentence on the main reason to be careful with these numbers."""

cols = ["symbol", "name", "asset_class", "segment", "usable_trades", "trades_with_direction",
        "r2_1s", "r2_10s", "r2_1m", "n_test", "last_trade_accuracy",
        "auc_last_trade_only", "auc_order_flow_only", "auc_both",
        "quotes_per_min_before", "quotes_per_min_at_release"]
args = [F.col(c) for c in cols]
args.append(F.coalesce(F.col("cpi_quote_multiple").cast("string"),
                       F.lit("not defined, because there were almost no quote updates before the release")))

f = spark.table("workspace.default.ai_symbol_facts")
df = (f.withColumn("prompt", F.format_string(template, *args))
       .withColumn("raw_response", F.expr("ai_query('system.ai.gpt-oss-120b', prompt)")))

num = "'[0-9]+([.][0-9]+)?'"
out = (df
  .withColumn("ai_evidence", F.lower(F.regexp_extract("raw_response", r"(?im)^\W*EVIDENCE\W*(\w+)", 1)))
  .withColumn("ai_brief",    F.regexp_extract("raw_response", r"(?im)^\W*BRIEF\W*(.+)$", 1))
  .withColumn("ai_caveat",   F.regexp_extract("raw_response", r"(?im)^\W*CAVEAT\W*(.+)$", 1))
  .withColumn("rule_evidence",
      F.when(F.col("n_test") < 300, "insufficient")
       .when((F.col("auc_both") - F.col("auc_last_trade_only") >= 0.02)
             | (F.col("auc_order_flow_only") >= 0.6), "weak")
       .otherwise("none"))
  .withColumn("agree", F.col("ai_evidence") == F.col("rule_evidence"))
  .withColumn("unsupported_numbers", F.expr(
      f"array_except(regexp_extract_all(concat(ai_brief, ' ', ai_caveat), {num}, 0), "
      f"regexp_extract_all(prompt, {num}, 0))"))
  .withColumn("numbers_ok", F.size("unsupported_numbers") == 0))

(out.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.default.ai_symbol_briefs"))

b = spark.table("workspace.default.ai_symbol_briefs")
b.select("symbol", "ai_evidence", "rule_evidence", "agree", "numbers_ok").orderBy("symbol").show()
b.select("symbol", "ai_brief", "ai_caveat").orderBy("symbol").show(truncate=False, vertical=True)