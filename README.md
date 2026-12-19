# MS Dynamics CRM Lakehouse & Anomaly Triage Pipeline

An end-to-end, incremental data engineering pipeline for CRM data. It extracts account and opportunity records from a Dataverse-style OData v4 API, lands them raw, cleans and deduplicates them in PySpark, upserts them into a dimensional SQL model, reconciles every run, and hands any anomaly to a read-only AI triage agent that writes a root-cause brief.

> **Status:** work in progress. See the [Build Roadmap](#build-roadmap) for what is done.

---

## Data Source

Real MS Dynamics 365 environments aren't freely available, so this project uses a **mock Dataverse Web API** that reproduces the OData v4 format a real Dynamics environment returns:

- Server-side paging with `@odata.nextLink`
- `$select` and `$filter=modifiedon gt <timestamp>` query options
- Lookup columns such as `_parentaccountid_value`
- Option-set labels in `@OData.Community.Display.V1.FormattedValue` annotations
- Bearer-token authentication and `429 Too Many Requests` throttling with `Retry-After`

The **same extractor** is also demonstrated against the public [TripPin OData v4 sample service](https://services.odata.org/V4/TripPinService) (`ingestion/examples/trippin_demo.py`), so it is proven against a real external API. Pointing the pipeline at a real Dynamics 365 environment requires changing only the URL and the token source.

---

## Architecture (Medallion Pattern)


[ Mock Dataverse Web API (OData v4) ]   paginated JSON, token auth, throttling
                 │
                 ▼  1. BRONZE — Python extractor (ingestion/)
     Raw JSON landed unchanged, partitioned by load date: bronze/<table>/dt=YYYY-MM-DD/
     Only records with modifiedon newer than the last watermark are requested.
                 │
                 ▼  2. SILVER — PySpark (spark_jobs/)
     Flatten lookups, cast types, map option sets (statecode → label),
     quarantine invalid rows to dead_letter/ with an error reason,
     deduplicate: ROW_NUMBER() OVER (PARTITION BY id ORDER BY modifiedon DESC) = 1
     ──► Parquet (silver/)
                 │
                 ▼  3. GOLD — PostgreSQL (warehouse_sql/)
     Staging table → idempotent MERGE into dim_accounts and fact_opportunities
     Reconciliation: row counts and sum(estimatedvalue), bronze vs silver + dead_letter vs gold
     Watermark advanced only after gold loads and reconciles successfully
                 │
                 ▼  4. OBSERVABILITY (agent_triage/)
     4a. Rule-based anomaly checks on run metrics
     4b. Read-only AI agent investigates flagged runs and writes a root-cause brief


---

## Key Engineering Decisions

**Incremental loads with a `modifiedon` watermark.** Each run requests only records changed since the last successful load, instead of scanning whole tables.
- The watermark moves **only after gold loads and reconciliation pass**, so a failed run never skips data.
- Records sharing the watermark timestamp are handled with `>=` plus deduplication, so none are missed at the boundary.

**Fault isolation with a dead-letter area.** Malformed payloads and invalid values (for example `estimatedvalue < 0` or a missing primary key) are written to `dead_letter/` with an error reason, instead of failing the whole batch.

**Idempotent loads with `MERGE`.** Silver data is written to a staging table and merged into gold on the Dataverse GUID. Re-running any date updates changed records in place and never creates duplicates.

**Reconciliation on every run.** Row counts and `sum(estimatedvalue)` are compared across layers (bronze = silver + dead_letter; silver = rows merged into gold). A mismatch blocks the watermark update and raises an alert.

**Read-only agent guardrails.** The triage agent can call only read-only tools (run metrics, dead-letter error summaries, schema differences). It has no write access to any table, and every brief is for a human to review.

---

## Known Limitations

- **Deletes are not captured.** A deleted Dynamics record no longer appears in a `modifiedon` query. In a real environment this would use Dataverse change tracking or a periodic full key comparison.
- **Mock source.** Volumes, timings and throttling are simulated, not measured against a production Dynamics tenant.
- **Single machine.** Spark runs in local mode; the code is written to run unchanged on a cluster.

---

## How to Run

```bash
pip install -r requirements.txt

# 1. Start the mock Dataverse API (local web server)
python ingestion/mock_dataverse_api.py

# 2. Run the pipeline for one load date
python run_pipeline.py --date 2026-12-19

# 3. Run the tests
pytest tests/
```

---

## Repository Structure

```text
├── ingestion/
│   ├── mock_dataverse_api.py   # Local OData v4 server: paging, token auth, throttling
│   ├── extractor.py            # Paged extraction, retry/backoff, watermark, raw JSON writer
│   └── examples/
│       └── trippin_demo.py     # Same extractor run against the public TripPin OData service
├── spark_jobs/                 # Bronze → silver: flatten, cast, map option sets, quarantine, dedupe
├── warehouse_sql/              # DDL, staging + MERGE upserts, reconciliation queries
├── agent_triage/               # Anomaly rules and the read-only triage agent
├── tests/                      # Unit tests (dedupe keeps latest record, bad rows go to dead_letter, …)
├── notes/                      # SQL-to-PySpark reference and design trade-offs
├── run_pipeline.py             # Runs every layer for a given load date
├── requirements.txt
└── README.md
```

---

## Build Roadmap

- [ ] **Phase 1a — Extraction (Python):** paged extractor demonstrated against the public TripPin OData service
- [ ] **Phase 1b — Mock source (Python):** mock Dataverse Web API with token auth, `modifiedon` filtering and throttling; extractor with watermark and retry
- [ ] **Phase 2 — Silver (PySpark):** flatten lookups, map `statecode` option sets, quarantine bad rows, deduplicate, write Parquet
- [ ] **Phase 3 — Gold (SQL):** star schema (`dim_accounts`, `fact_opportunities`), staging + `MERGE`, row and sum reconciliation
- [ ] **Phase 4a — Anomaly rules:** flag runs where volume drops more than 2 standard deviations below the 7-day average, or dead-letter rows exceed 5%
- [ ] **Phase 4b — Triage agent:** read-only AI agent that investigates flagged runs and writes a root-cause brief
- [ ] **Finish:** `run_pipeline.py` entry point, tests, and the Results section below

---

## Results

*To be added as phases complete:* a sample run log, the reconciliation table for a full load and an incremental load, a re-run showing zero duplicates, and an example triage brief.

---

## Tech Stack

Python (requests, Flask), PySpark, Parquet, PostgreSQL, pytest, and an LLM API for the triage agent.
