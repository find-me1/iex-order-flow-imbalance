# data/raw

This folder holds the raw IEX DEEP capture. The file is not in Git because it is
11.6 GB.

## The file

|            |                                                                                             |
| ---------- | ------------------------------------------------------------------------------------------- |
| Name       | `deep_20260911.pcap.gz`                                                                     |
| What it is | IEX Historical DEEP data (the full order-book depth feed) for one trading day, Sep 11, 2026 |
| Source     | https://iextrading.com/trading/market-data/#hist-download                                   |
| Size       | 11,603,235,233 bytes (about 11.6 GB), a gzip-compressed binary packet capture               |
| Content    | 403,398,808 messages across about 8,000 or more symbols                                     |

## How to get it

1. Open the source link above and find the DEEP file for Sep 11, 2026.
2. Download it and save it in this folder as `deep_20260911.pcap.gz`.
3. Check that the file size is 11,603,235,233 bytes.

## How it is used

- **Phase 2:** `src/data_access.py` streams this file and keeps the five symbols
  (SPY, QQQ, IWM, EMB, VCSH) as Parquet parts in `data/interim/deep_20260911/`
  (79 parts, 7.87 million rows). Parsing takes about 10 hours, so the pipeline skips
  it when the parts already exist. `python src/pipeline.py --reparse` forces it.
- **Phase 3:** Databricks does not read this file. It starts from the 79 Parquet
  parts, uploaded to a Unity Catalog volume (see `databricks/01_bronze_ingest`).

You only need the raw file to re-parse from scratch. A small sample of the parsed
data is in `data/samples/`.
