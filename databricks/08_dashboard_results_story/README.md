# 08 Dashboard and results story

## What this stage does

Presents the project's results as one Databricks dashboard, **IEX Order Flow Results**,
and a short results story. The dashboard reads the summary tables from stages 06
and 07 and the event minutes from stage 04. This stage trains nothing and writes no
tables.

**Dashboard:** [open in Databricks](https://dbc-2df148da-0e2e.cloud.databricks.com/dashboardsv3/01f1f507a5231e3d9243e23af25d4502/published?o=7474656345736659) (needs access to our Databricks workspace; the [PDF snapshot](dashboard.pdf) shows the same page)

## The results story

1. **Order flow is linked to price moves in the same window.** Over the same second
   it explains a large share of IWM's price change (r2 0.39) and a moderate share for
   SPY and QQQ (0.14 and 0.12). SPY moves about 2.3 cents per 1000 shares of net flow.
2. **It does not help predict the next trade.** No model beat "same as the last trade"
   on accuracy for any symbol. Adding order flow raises AUC a little for IWM and QQQ
   only.
3. **The CPI release shows up in quote activity.** SPY's quote updates rose from about
   305 to 1646 per minute in the five minutes after 8:30 AM ET, and EMB's rose about 17
   times. QQQ and IWM had a one-minute burst at the release (344 and 122 updates), and
   QQQ's much larger activity from about 8:41 AM looks like the pre-market build-up
   toward the open. VCSH showed no visible reaction.

## What is on the dashboard

| Part                                       | Dataset (SQL in the notebook) | Type                 | Fields                                                         |
| ------------------------------------------ | ----------------------------- | -------------------- | -------------------------------------------------------------- |
| Headline                                   | none                          | text box             | the three points above                                         |
| Share of price change explained, by window | `uc1_price_impact`            | grouped bar          | x: symbol<br>y: 1 second, 10 seconds, 1 minute                 |
| Next-trade accuracy                        | `uc2_next_trade`              | grouped bar          | x: symbol<br>y: Same as last trade, Model with order flow      |
| Symbol filter                              | `uc3_quote_minutes`           | single-select filter | symbol                                                         |
| Quote updates per minute around 8:30 AM ET | `uc3_quote_minutes`           | line                 | x: `minute_vs_release`<br>y: `quote_updates`<br>colour: symbol |
| Briefings written by `ai_query`            | `ai_briefs`                   | table                | symbol, Evidence, Briefing, Caveat                             |
| Read with care                             | none                          | text box             | limitations                                                    |

The bond ETFs are labelled "(thin data)" and "(few trades)" on the charts so their tall
bars are not read as findings. In the briefings table, click the arrow on a cell to read
the full text.

## Limitations

- One trading day and one data release, so the findings describe that day and do not
  show cause.
- EMB and VCSH have too few trades and test trades to draw conclusions. VCSH's AUC of
  1.0 in its briefing is not meaningful, because all 54 test trades went the same way as
  the trade before.
- The `ai_query` briefings are checked for invented numbers but not for tone. Their
  wording is sometimes more positive than the evidence, for example saying order flow
  "improves" prediction when only AUC, not accuracy, improved. Read them with the
  evidence rating beside them.
- Pre-market quoting is thin and uneven (SPY goes quiet after about 8:40 AM ET). We did
  not explain this. In the regular session all five symbols are active every minute.

## Files in this folder

| File                                                             | Contents                                                                                                |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| [`08_dashboard_results_story.py`](08_dashboard_results_story.py) | The SQL behind each dashboard dataset. Running it shows the same four tables the charts are drawn from. |
| [`dashboard.pdf`](dashboard.pdf)                                 | A snapshot of the published dashboard.                                                                  |

## How to run

1. Run stages 01 to 07 first.
2. Import `08_dashboard_results_story.py` (**Workspace**, then **Import**), attach
   serverless compute and run the cell. It shows the four datasets.
3. To rebuild the dashboard, go to **Dashboards**, then **Create dashboard**. On the
   **Data** tab, add one SQL dataset for each query in the notebook, using the dataset
   names in the table above. On the page, add the charts and text boxes as listed in
   the table.
4. Publish with **Share data permission**, so viewers see the charts using the
   publisher's access, and leave the pre-compute option off. The publishing account must
   keep read access to the tables behind the dashboard. Do not re-create those tables
   from another account.
