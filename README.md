World Bank Data Pipeline - 

Overview
This repository contains a set of automated scripts to fetch World Bank project data, extract metadata, process PDF documents, and generate structured CSV outputs.
The pipeline can be executed as a single end-to-end process or step-by-step depending on your needs.

Prerequisites
Install all dependencies before running any script:

pip install -r requirements.txt

Option 1 — Run the Complete Pipeline (Recommended)
A single command runs the entire workflow and generates all outputs:
python run_worldbank_pipeline.py

This will perform:
Project + document fetch
Metadata generation
Theme extraction
PDF extraction (PP/PAD/PID etc.)
All CSVs saved in a date-stamped folder (e.g., 14122025/)

Option 2 — Run Step-By-Step (Modular Execution)
Step 1: Fetch projects + documents
python unified_fetch.py
This creates a folder:

data_cache/
    ├── projects.json
    └── documents.json


These files contain raw project metadata and document listings.
A progress tracker is also generated during execution:
theme_data_checkpoint.json

Step 2: Generate Project Metadata CSV
python project_metadata_csv.py
This script creates a folder based on the current date:
14122025/

Inside that folder, you will find:
worldbank_projects_metadata_14122025.csv

It also produces a progress tracker:
metadata_progress.json

Step 3: Generate Themes CSV
python theme_list_csv.py

This generates:
worldbank_themes_14122025.csv


It updates the same theme progress tracker:
theme_data_checkpoint.json

Step 4: Extract Pending Implementation (PP) Records
python pp_pdf_extract.py

Outputs include:
pending_implementation_records_17102025.csv

This script also creates:
pp_pdf_cache/                   # Stores downloaded PP PDFs
pp_extraction_progress.json     # Tracks extraction progress

Generated Checkpoint / Progress Files

Each major script maintains a progress tracker to support recovery and incremental processing:

Script	                    Progress File	                              Purpose
unified_fetch.py	          theme_data_checkpoint.json	      Tracks project + theme extraction progress
project_metadata_csv.py	    metadata_progress.json	          Tracks metadata generation progress
pp_pdf_extract.py	          pp_extraction_progress.json	      Tracks PDF processing and extracted records

Folder Structure Overview
root/
├── data_cache/
│   ├── projects.json
│   └── documents.json
│
├── pp_pdf_cache/
│   └── <cached PDF files>
│
├── 14122025/
│   ├── worldbank_projects_metadata_14122025.csv
│   ├── worldbank_themes_14122025.csv
│   └── pending_implementation_records_17102025.csv
│
├── *.py (scripts)
├── requirements.txt
└── progress JSON files

Notes - 
All date-based folder names follow DDMMYYYY format.
Scripts can be safely re-run; checkpoint files prevent duplication and support incremental updates.
CSV files represent cleaned, structured outputs ready for analytics or downstream automation.
