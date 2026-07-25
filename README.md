# World Bank Data Pipeline

## Overview
This repository contains a set of automated scripts to fetch World Bank project
data, extract metadata, process PDF documents, and generate structured CSV
outputs. The pipeline can be executed as a single end-to-end process or
step-by-step depending on your needs.

All API calls go through a shared HTTP layer with automatic retry, exponential
backoff and timeouts, so transient World Bank API errors do not truncate a run.
Failed items are retried automatically before a stage finishes, and anything
still failing is written to a `*_failed_*.json` file rather than silently
dropped.

## Prerequisites
Install all dependencies before running any script:

```
pip install -r requirements.txt
```

Python 3.11+ is recommended. No system packages (poppler/tesseract) are
required.

## Option 1 — Run the Complete Pipeline (Recommended)
A single command runs the entire workflow and generates all outputs:

```
python run_worldbank_pipeline.py
```

This will perform, in order:
1. Project + document fetch (`unified_fetch.py`)
2. Metadata generation (`project_metadata_csv.py`)
3. Theme extraction (`theme_list_csv.py`)
4. Pending-implementation extraction from procurement-plan PDFs (`pp_pdf_extract.py`)

All CSVs are saved in a date-stamped folder (e.g. `14122025/`). Every stage of a
single run shares one date stamp, even if the run crosses midnight.

## Option 2 — Run Step-By-Step (Modular Execution)

### Step 1: Fetch projects + documents
```
python unified_fetch.py
```
This creates:
```
data_cache/
    ├── all_projects.json     # active + pipeline projects
    └── all_documents.json    # latest PP / PID / PAD document per project
```
If any projects cannot be fetched after retries, their IDs are written to
`data_cache/failed_projects.json`.

### Step 2: Generate Project Metadata CSV
```
python project_metadata_csv.py
```
Creates a date-based folder (e.g. `14122025/`) containing:
```
worldbank_projects_metadata_14122025.csv
```
Progress tracker: `metadata_progress_14122025.json`
Also creates `pid_pdf_cache/` (parsed implementing-agency data cached per PID
PDF, so repeat runs skip re-downloading them).

### Step 3: Generate Themes CSV
```
python theme_list_csv.py
```
Generates:
```
worldbank_themes_14122025.csv
```
Progress tracker: `theme_data_checkpoint_14122025.json`

### Step 4: Extract Pending Implementation (PP) Records
```
python pp_pdf_extract.py
```
Outputs:
```
pending_implementation_records_14122025.csv
```
Also creates:
```
pp_pdf_cache/                          # parsed PP-PDF results, cached per URL
pp_extraction_progress_14122025.json   # projects completed successfully
pp_extraction_failed_14122025.json     # projects still failing after retries (if any)
```
PDF parsing runs across multiple worker processes. There is no PDF size limit by
default, so large procurement plans (which often carry the most records) are
fully processed.

## Generated Checkpoint / Progress Files

Each major script maintains a run-dated progress tracker to support recovery and
incremental processing. Because the trackers are date-stamped, a run on a new
day starts clean instead of skipping work recorded on a previous day.

| Script | Progress file | Purpose |
| --- | --- | --- |
| `unified_fetch.py` | `data_cache/failed_projects.json` | Projects that failed to fetch (if any) |
| `project_metadata_csv.py` | `metadata_progress_DDMMYYYY.json` | Tracks metadata generation progress |
| `theme_list_csv.py` | `theme_data_checkpoint_DDMMYYYY.json` | Tracks theme extraction offset |
| `pp_pdf_extract.py` | `pp_extraction_progress_DDMMYYYY.json` | Tracks completed projects |
| `pp_pdf_extract.py` | `pp_extraction_failed_DDMMYYYY.json` | Projects still failing after retries |

## Optional Environment Variables

| Variable | Effect |
| --- | --- |
| `WORLDBANK_RUN_DATE` | Override the `DDMMYYYY` stamp (set automatically by the orchestrator) |
| `PP_PARSE_WORKERS` | Number of PDF-parsing worker processes (default: CPU-based) |
| `PP_MAX_PDF_MB` | Re-introduce a PP PDF size cap in MB (default: none) |

## Folder Structure Overview
```
root/
├── run_worldbank_pipeline.py       # orchestrator
├── unified_fetch.py                # step 1
├── project_metadata_csv.py         # step 2
├── theme_list_csv.py               # step 3
├── pp_pdf_extract.py               # step 4
├── project_list_active_pipeline.py # project list fetch (shared)
├── document_list_latest_document.py# document list fetch (shared)
├── pid_pdf_extract.py              # implementing-agency extraction (shared)
├── http_client.py                  # retry/backoff/timeout HTTP layer
├── disk_cache.py                   # per-URL PDF result cache
├── requirements.txt
│
├── data_cache/
│   ├── all_projects.json
│   └── all_documents.json
├── pp_pdf_cache/                   # cached PP-PDF parse results
├── pid_pdf_cache/                  # cached PID-PDF agency data
│
├── 14122025/                       # date-stamped outputs (DDMMYYYY)
│   ├── worldbank_projects_metadata_14122025.csv
│   ├── worldbank_themes_14122025.csv
│   └── pending_implementation_records_14122025.csv
│
└── *_DDMMYYYY.json                 # progress / checkpoint files
```

## Notes
- All date-based folder names follow `DDMMYYYY` format.
- Scripts can be safely re-run; progress files prevent duplication and support
  incremental updates and crash recovery.
- The `pp_pdf_cache/` and `pid_pdf_cache/` folders make repeat runs much faster —
  keep them between runs. For a fully fresh run, delete `data_cache/`, the cache
  folders, that day's progress `*.json` files, and the current date folder.
- CSV files represent cleaned, structured outputs ready for analytics or
  downstream automation.
