# MS Dynamics CRM Lakehouse & Anomaly Triage Pipeline

An end-to-end incremental data engineering pipeline that ingests CRM opportunity and account data from an MS Dynamics (Dataverse OData) API, processes and deduplicates records in PySpark, upserts dimensional SQL tables, and runs an automated read-only triage agent on anomalies.

## Architecture (Medallion Pattern)

```text
[ MS Dynamics OData API ]  (Paginated JSON + modifiedon watermark)
           │
           ▼  1. BRONZE — Python (ingestion/)
    Raw JSON landed as-is by partition date (dt=YYYY-MM-DD/)
           │
           ▼  2. SILVER — PySpark (spark_jobs/)
    Flatten nested lookups, cast types, quarantine bad rows -> dead_letter/,
    deduplicate updates via ROW_NUMBER() OVER (PARTITION BY id ORDER BY modifiedon DESC)
    ──► Compressed Parquet (data/silver/)
           │
           ▼  3. GOLD — SQL (warehouse_sql/)
    Idempotent MERGE into fact_opportunities & dim_accounts + reconciliation checks
           │
           ▼  4. OBSERVABILITY — Agentic AI (agent_triage/)
    Triggered on reconciliation/volume drops; inspects metadata & outputs root-cause brief
```

## Key Engineering Decisions
* **Incremental Watermarking (`modifiedon`):** Tracks the high-watermark timestamp from the previous successful run so daily extractions pull only changed records rather than full table scans.
* **Fault Isolation (`dead_letter/`):** Malformed JSON payloads or invalid amounts (e.g., `estimatedvalue < 0`) are quarantined with error reasons rather than failing the batch.
* **Idempotent Loads (`MERGE`):** Re-running any date partition updates modified deals in-place without introducing duplicate rows into Gold tables.
* **Read-Only Agent Guardrails:** The anomaly triage agent has strictly read-only access to row counts, dead-letter error distributions, and schema diffs—preventing autonomous writes to production tables.

## Repository Structure
```text
├── ingestion/          # Python OData extractor, watermark tracker & mock API generator
├── spark_jobs/         # PySpark Bronze-to-Silver flattening, deduplication & Parquet writer
├── warehouse_sql/      # DDL, MERGE upserts & source-to-target reconciliation SQL
├── agent_triage/       # Automated read-only root-cause investigator on pipeline alerts
├── notes/              # SQL-to-PySpark reference & architecture trade-offs
└── README.md
```

## Build Roadmap
- [ ] **Phase 1 (Python):** Build mock MS Dynamics OData generator + incremental watermark extractor (`ingestion/`)
- [ ] **Phase 2 (PySpark):** Flatten nested JSON, map option sets (`statecode`), deduplicate, and write Silver Parquet (`spark_jobs/`)
- [ ] **Phase 3 (SQL):** Create star-schema tables (`fact_opportunities`, `dim_accounts`), `MERGE` upsert, and row/sum reconciliation (`warehouse_sql/`)
- [ ] **Phase 4 (Agentic AI):** Add read-only incident triage agent triggered by volume anomalies (`agent_triage/`)
