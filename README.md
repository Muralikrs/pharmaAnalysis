# Healthcare & Pharma Medallion Project (Azure Data Engineering)

15 healthcare / pharma tables, 4 data batches, Bronze \-\> Silver \-\> Gold. **CSV configuration**, **1 bronze pipeline**, **2 silver pipelines (full / delta)**, **2 gold notebooks**. All data is synthetic. Notebooks are real Databricks notebooks (`.ipynb`, cell by cell).

## 1\. Folder structure

```
pharma_medallion_project/
├── README.md
├── notebooks/                          <- import these into Databricks (Workspace > Import)
│   ├── 00_common_functions.ipynb       shared functions (config reader, cleaning, gold builder, logging)
│   ├── 01_bronze_load.ipynb            BRONZE pipeline  - all 15 tables
│   ├── 02_silver_full_load.ipynb       SILVER pipeline 1 - 6 full-load tables  (overwrite)
│   ├── 03_silver_delta_load.ipynb      SILVER pipeline 2 - 9 delta tables      (MERGE / upsert)
│   ├── 04_gold_clinical_operations.ipynb       5 gold tables
│   ├── 05_gold_pharmacy_inventory_claims.ipynb 4 gold tables
│   └── 06_run_all_batches.ipynb        optional orchestrator: batches 1-4 -> gold in one click
├── data/
│   ├── landing/                        <- UPLOAD THIS WHOLE FOLDER to ADLS / Volume (this is base_path)
│   │   ├── config/pipeline_config.csv  the configuration file
│   │   └── batch_1 .. batch_4/<table>.csv   (60 files)
│   ├── generate_data.py                re-creates the data (reads the same config CSV)
│   ├── expected_silver_counts.csv      answer key
│   └── batch_profile.csv 
└── docs/  table_schemas.md, silver_ddl.sql, data_profile.md, generate_docs.py
```

2\. The configuration file (`config/pipeline_config.csv`)

One row per table. Columns:

| Column | Meaning |
| :---- | :---- |
| table\_name | table / file name (`<table>.csv`) |
| load\_type | `full` (whole snapshot every batch) or `delta` (only new \+ changed rows) |
| primary\_keys | business key; several keys separated by `|` |
| watermark\_col | column used to pick the latest row (delta tables, `last_modified_ts`) |
| enabled | `Y` / `N` \- switch a table on or off without touching code |
| load\_order | processing order |
| columns | `name:type:clean_rule` items separated by a space |

Types: `str`, `int`, `dec` (decimal 12,2), `date`, `ts`. Clean rules: `upper`, `lower`, `initcap`, `trim`, `gender`, `email`, `phone`, `abs`, `parse`, `none`.

**Add a table** \= add one CSV row \+ its data files. No notebook change needed.

## 3\. The 15 tables

**6 full-load:** hospital, doctor, drug, manufacturer, insurance\_provider, diagnosis\_code **9 delta:** patient, appointment, admission, prescription, prescription\_item, lab\_result, pharmacy\_dispense, insurance\_claim, drug\_inventory

Relationships: patient \-\> appointment \-\> prescription \-\> prescription\_item \-\> drug \-\> manufacturer; prescription \-\> pharmacy\_dispense; patient \-\> admission \-\> insurance\_claim \-\> insurance\_provider; appointment \-\> lab\_result; doctor \-\> hospital; drug \+ hospital \-\> drug\_inventory. Full column list: `docs/table_schemas.md`.

## 4\. The pipelines

| Notebook | Reads | Writes | Logic |
| :---- | :---- | :---- | :---- |
| **01\_bronze\_load** | CSV batch files | `bronze.<table>` (15) | all columns STRING \+ `_batch_id`, `_source_file`, `_ingested_at`; append; re-run safe |
| **02\_silver\_full\_load** | bronze, config rows `full` | `silver.<table>` (6) | clean \-\> quarantine missing keys \-\> de-duplicate \-\> **overwrite** |
| **03\_silver\_delta\_load** | bronze, config rows `delta` | `silver.<table>` (9) | clean \-\> quarantine \-\> latest row per key by watermark \-\> **MERGE** (update if newer, insert if new) |
| **04 / 05 gold notebooks** | silver | `gold.*` (9) | aggregations \+ optimisation (see below) |
| **06\_run\_all\_batches** | calls 01 \-\> 02 \-\> 03 for batches 1-4, then 04, 05 |  | optional; ADF can call the same notebooks with `batch_id` |

Widgets (bronze / silver): `base_path`, `catalog` (default `hive_metastore`), `config_path` (blank \= `<base_path>/config/pipeline_config.csv`), `batch_id` (1-4 or ALL), `tables` (ALL or comma list). Every step is logged in `ops.pipeline_run_log`; failed rows go to `silver._quarantine`.

## 5\. How to run

1. Upload `data/landing/` to ADLS Gen2 or a Unity Catalog Volume; note the path.  
2. Import all `.ipynb` files from `notebooks/` into **one** Databricks folder (they call each other with `%run ./00_common_functions`).  
3. Easiest: open `06_run_all_batches`, set `base_path` and `catalog`, run all cells. Step by step: run `01_bronze_load` (batch 1\) \-\> `02_silver_full_load` (batch 1\) \-\> `03_silver_delta_load` (batch 1), inspect, then repeat for batch 2, 3, 4, and finally the two gold notebooks.  
4. Compare silver counts with `data/expected_silver_counts.csv` (total 6,502 rows) and quarantine (60 rows).

## 6\. Dirty data injected into Bronze

| Problem | Silver fix |
| :---- | :---- |
| Exact duplicate rows | row\_number per key |
| Stale older version of a row (value starts with `STALE`) | keep latest by `last_modified_ts` |
| Missing business key (1 row per table per batch) | `silver._quarantine` |
| Dates as `yyyy-MM-dd` and `dd/MM/yyyy` (also timestamps) | try both formats |
| Gender M / male / FEMALE / f ... | Male / Female |
| Invalid / upper-case emails | lower-case, invalid \-\> NULL |
| Phones `+91-...`, `98765 43210`, `098...`, too short | last 10 digits, short \-\> NULL |
| Negative quantities / amounts | `abs()` |
| `''`, `NULL`, `N/A` text | real NULL |
| Spaces and wrong case in IDs / names | trim \+ upper / initcap |

## 7\. Gold tables

**04\_gold\_clinical\_operations:** gold\_hospital\_kpis, gold\_doctor\_performance, gold\_patient\_360 (risk segment), gold\_lab\_abnormal\_summary, gold\_readmission\_30d (window `LAG`) **05\_gold\_pharmacy\_inventory\_claims:** gold\_daily\_pharmacy\_sales (partitioned by month), gold\_drug\_utilization (rank in class), gold\_inventory\_risk, gold\_claims\_summary

Optimisations to discuss: AQE \+ fewer shuffle partitions for small data, broadcast hints for dimensions, pre-aggregation in CTEs, partition only the large time-based table, `OPTIMIZE ZORDER BY`, optimizeWrite / autoCompact, `ANALYZE TABLE`, MERGE instead of full rewrite.

## 8\. Student tasks

1. **Bronze:** load all batches; prove that re-running a batch creates no duplicates.  
2. **Silver:** explain every rule in `clean_col()`; match the answer key; find the 60 quarantined rows; confirm no `STALE` value survives in silver.  
3. **Delta:** run `DESCRIBE HISTORY silver.patient` and show how batches 2-4 updated old rows.  
4. **Gold:** add two gold tables of your own; compare run time with and without ZORDER in the Spark UI.  
5. **Engineering:** add a 16th table only through the CSV; schedule the notebooks from ADF; bonus \- make `patient` SCD Type 2\.

## 9\. Notes

* Written for Databricks DBR 13.3+ / serverless (`try_cast`, `try_to_timestamp`, `_metadata.file_path`).  
* The notebooks could not be executed where this package was built (no Spark available). Code cells were syntax-checked and the data was generated and profiled \- please do one dry run in your workspace first.  
* Regenerate data: `python data/generate_data.py` then `python docs/generate_docs.py`.