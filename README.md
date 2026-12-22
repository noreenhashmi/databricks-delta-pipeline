# Databricks Delta Pipeline

Medallion-style pipeline (bronze → silver → gold) using Delta Lake: ingest raw events, clean and deduplicate in silver, aggregate in gold.

## Layers
- **Bronze:** raw events as received
- **Silver:** typed, cleaned, deduplicated records
- **Gold:** daily business aggregates for reporting

## Skills shown
Databricks, Delta Lake, PySpark, medallion architecture, MERGE/upsert.
