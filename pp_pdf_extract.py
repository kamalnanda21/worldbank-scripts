import os
import sys
import pandas as pd
import requests
from io import BytesIO
import pdfplumber
import json
from typing import Dict, List, Optional
from datetime import datetime
from project_list_active_pipeline import fetch_worldbank_projects
from document_list_latest_document import fetch_project_documents
from run_worldbank_pipeline import get_output_directory, get_run_date, progress_file
import concurrent.futures
import wordninja

import http_client
import disk_cache

# Constants (add these to existing constants)
DATA_CACHE_DIR = "data_cache"
PROJECTS_FILE = os.path.join(DATA_CACHE_DIR, "all_projects.json")
DOCUMENTS_FILE = os.path.join(DATA_CACHE_DIR, "all_documents.json")

# Constants
current_date = get_run_date()
output_dir = get_output_directory()
OUTPUT_CSV = os.path.join(output_dir, f"pending_implementation_records_{current_date}.csv")
# Run-dated so a new day never inherits yesterday's "already processed" list.
PROGRESS_FILE = progress_file("pp_extraction_progress")
FAILED_FILE = progress_file("pp_extraction_failed")
PDF_CACHE_DIR = "pp_pdf_cache"

PDF_CACHE_EXPIRY = 86400 * 7  # 7 days in seconds

# No size limit: large procurement plans are exactly the ones carrying the most
# records (one 93MB / 3,042-page plan alone holds hundreds), so skipping them
# silently drops real data. Set PP_MAX_PDF_MB to re-introduce a cap if a
# pathological file ever needs excluding.
_max_mb = os.environ.get("PP_MAX_PDF_MB")
MAX_PDF_SIZE = int(float(_max_mb) * 1024 * 1024) if _max_mb else None

# Update CSV_COLUMNS to include timeline columns
INTERNAL_COLUMNS = [
    'project_id', 'project_name', 'doc_id', 'doc_date', 'activity_reference_no',
    'pdf_url',  # Moved pdf_url to appear after activity_reference_no
    'loan_credit_no', 'component', 'review_type', 'method', 'market_approach',
    'process_status', 'estimated_amount', 'actual_amount', 'contract_type',
    # Timeline columns
    'terms_of_reference_planned', 'terms_of_reference_actual',
    'expression_of_interest_planned', 'expression_of_interest_actual',
    'short_list_rfp_planned', 'short_list_rfp_actual',
    'rfp_issued_planned', 'rfp_issued_actual',
    'tech_proposal_opening_planned', 'tech_proposal_opening_actual',
    'tech_evaluation_planned', 'tech_evaluation_actual',
    'combined_evaluation_planned', 'combined_evaluation_actual',
    'signed_contract_planned', 'signed_contract_actual',
    'contract_completion_planned', 'contract_completion_actual'
]

CSV_COLUMNS = [
    'Project ID', 'Project Name', 'Document ID', 'Document Date', 'Description',
    'PDF URL',
    'Loan / Credit No.', 'Component', 'Review Type', 'Method', 'Market Approach',
    'Process Status', 'Estimated Amount (US$)', 'Actual Amount (US$)', 'Contract Type',
    # Timeline columns
    'Terms of Reference (Planned)', 'Terms of Reference (Actual)',
    'Expression of Interst Notice (Planned)', 'Expression of Interst Notice (Actual)',
    'Short List and Draft Request for Proposals (Planned)', 'Short List and Draft Request for Proposals (Actual)',
    'Request for Proposals Issued (Planned)', 'Request for Proposals Issued (Actual)',
    'Opening of Technical Proposals (Planned)', 'Opening of Technical Proposals (Actual)',
    'Evaluation of Technical Proposal (Planned)', 'Evaluation of Technical Proposal (Actual)',
    'Combined Evaluation Report (Planned)', 'Combined Evaluation Report (Actual)',
    'Signed Contract (Planned)', 'Signed Contract (Actual)',
    'Contract Completion (Planned)', 'Contract Completion (Actual)'
]

# Mapping from internal column keys to the CSV header names
COLUMN_MAPPING = {
    'project_id': 'Project ID',
    'project_name': 'Project Name',
    'doc_id': 'Document ID',
    'doc_date': 'Document Date',
    'activity_reference_no': 'Description',
    'pdf_url': 'PDF URL',
    'loan_credit_no': 'Loan / Credit No.',
    'component': 'Component',
    'review_type': 'Review Type',
    'method': 'Method',
    'market_approach': 'Market Approach',
    'process_status': 'Process Status',
    'estimated_amount': 'Estimated Amount (US$)',
    'actual_amount': 'Actual Amount (US$)',
    'contract_type': 'Contract Type',
    'terms_of_reference_planned': 'Terms of Reference (Planned)',
    'terms_of_reference_actual': 'Terms of Reference (Actual)',
    'expression_of_interest_planned': 'Expression of Interst Notice (Planned)',
    'expression_of_interest_actual': 'Expression of Interst Notice (Actual)',
    'short_list_rfp_planned': 'Short List and Draft Request for Proposals (Planned)',
    'short_list_rfp_actual': 'Short List and Draft Request for Proposals (Actual)',
    'rfp_issued_planned': 'Request for Proposals Issued (Planned)',
    'rfp_issued_actual': 'Request for Proposals Issued (Actual)',
    'tech_proposal_opening_planned': 'Opening of Technical Proposals (Planned)',
    'tech_proposal_opening_actual': 'Opening of Technical Proposals (Actual)',
    'tech_evaluation_planned': 'Evaluation of Technical Proposal (Planned)',
    'tech_evaluation_actual': 'Evaluation of Technical Proposal (Actual)',
    'combined_evaluation_planned': 'Combined Evaluation Report (Planned)',
    'combined_evaluation_actual': 'Combined Evaluation Report (Actual)',
    'signed_contract_planned': 'Signed Contract (Planned)',
    'signed_contract_actual': 'Signed Contract (Actual)',
    'contract_completion_planned': 'Contract Completion (Planned)',
    'contract_completion_actual': 'Contract Completion (Actual)',
}

# Batch processing constants
# Progress is checkpointed every BATCH_SIZE completed projects (there are no
# processing batches anymore - all PDFs share one pool).
BATCH_SIZE = 100
MAX_WORKERS = 12  # Retained for compatibility with any external caller

# PDF work is a download (I/O) followed by a pdfplumber parse, and that parse is
# CPU-bound pure Python. Threads cannot run it in parallel because of the GIL -
# a full run measured 100% of exactly one core - so parsing is spread across
# worker *processes* instead. Overridable via PP_PARSE_WORKERS.
def _default_parse_workers():
    try:
        cores = os.cpu_count() or 4
    except NotImplementedError:
        cores = 4
    # Leave headroom for the OS; more than 8 gives little back on this workload.
    return max(2, min(8, cores - 2))


PARSE_WORKERS = int(os.environ.get("PP_PARSE_WORKERS") or _default_parse_workers())

# Failed projects are retried automatically at the end of the run, before it is
# reported complete. Anything still failing after these rounds is a genuine
# problem (a removed PDF, a malformed file) rather than a network blip.
FINAL_RETRY_ROUNDS = 2
RETRY_BACKOFF = 5  # seconds, multiplied by the round number

import time

def get_cache_key(pdf_url):
    """Generate a unique cache key for a PDF URL"""
    return disk_cache.cache_key(pdf_url)

def setup_cache():
    """Create cache directory if it doesn't exist"""
    disk_cache.setup(PDF_CACHE_DIR)

def get_cached_results(pdf_url):
    """Try to get cached results for a PDF URL"""
    return disk_cache.load(PDF_CACHE_DIR, pdf_url, expiry=PDF_CACHE_EXPIRY)

def save_to_cache(pdf_url, results):
    """Save results to cache"""
    disk_cache.save(PDF_CACHE_DIR, pdf_url, results)

def format_date(date_str: str) -> str:
    """Convert ISO date (e.g. '2025-02-05T00:00:00Z') to 'M/D/YYYY' format."""
    try:
        dt = datetime.fromisoformat(date_str.replace("Z", "+00:00"))
        return f"{dt.month}/{dt.day}/{dt.year}"
    except Exception:
        return date_str

def extract_timeline_columns(headers: List[str]) -> Dict[str, str]:
    """
    Extract timeline column mappings from headers.
    Returns a dictionary mapping original column names to standardized names.
    """
    timeline_mapping = {}
    timeline_keywords = {
        'terms of reference': 'terms_of_reference',
        'expression of interest': 'expression_of_interest',
        'short list': 'short_list_rfp',
        'request for proposals as issued': 'rfp_issued',
        'opening of technical': 'tech_proposal_opening',
        'evaluation of tech': 'tech_evaluation',
        'combined evaluation': 'combined_evaluation',
        'signed contract': 'signed_contract',
        'contract completion': 'contract_completion'
    }
    
    for col in headers:
        col_lower = col.lower()
        for keyword, standard_name in timeline_keywords.items():
            if keyword in col_lower:
                if 'actual' in col_lower:
                    timeline_mapping[col] = f"{standard_name}_actual"
                else:
                    timeline_mapping[col] = f"{standard_name}_planned"
                break
    
    return timeline_mapping

def sanitize_string(text: str) -> str:
    """
    Sanitize a string by removing newlines, extra spaces and converting to lowercase.
    Also fixes spacing issues using wordninja.
    """
    if not isinstance(text, str):
        return ""
    # Basic cleaning (newlines, normalize spaces)
    cleaned = " ".join(text.lower().strip().replace("\n", " ").split())
    
    # For fields that commonly have spacing issues, use wordninja
    if any(term in cleaned for term in ["impleme", "implement", "internationa", "selecti", "consult", "qualifi", "digi", "assessemnt"]):
        return fix_distorted_text(cleaned)
    
    return cleaned

def fix_distorted_text(text):
    """
    Fix distorted text with unusual spacing using wordninja.
    This handles cases like "Pending Impleme ntation" by first removing all spaces,
    then intelligently splitting into words.
    """
    if not isinstance(text, str) or not text.strip():
        return ""
    
    # Handle hyphenated terms and preserve them
    if ' - ' in text:
        parts = text.split(' - ')
        fixed_parts = [fix_distorted_text(part) for part in parts]
        return ' - '.join(fixed_parts)
    
    # Fix common terms that wordninja splits incorrectly
    text = text.replace("s election", "selection")

    # Save slash-separated parts and process them separately
    if '/' in text:
        slash_parts = text.split('/')
        fixed_slash_parts = [fix_distorted_text(part) for part in slash_parts]
        return '/'.join(fixed_slash_parts)
    
    # Remove spaces to simulate how words get squished/distorted
    text_no_spaces = text.replace(" ", "")
    
    # Use wordninja to smartly split the merged text into real English words
    words = wordninja.split(text_no_spaces)
    
    # Post-process to fix common issues
    result = ' '.join(words)
    
    # Fix terms that wordninja consistently gets wrong
    corrections = {
        "least costs election": "least cost selection",
        "consultant qualifications election": "consultant qualification selection",
        "qualifications election": "qualification selection",
        "costs election": "cost selection"
    }
    
    for wrong, right in corrections.items():
        if wrong in result.lower():
            # Case-preserving replacement
            start_idx = result.lower().find(wrong)
            end_idx = start_idx + len(wrong)
            result = result[:start_idx] + right + result[end_idx:]
    
    return result

def clean_description(text: str) -> str:
    """
    Remove everything before the last slash and apply common corrections.
    """
    # Handle empty or None values
    if not text or not isinstance(text, str):
        return ""
    
    # Find the position of the last '/' character
    last_slash_index = text.rfind('/')
    if last_slash_index != -1:
        text = text[last_slash_index + 1:].strip()
    
    return text

def combine_header_rows(header_rows: List[List[str]]) -> List[str]:
    """
    Combine multiple header rows into one list of headers.
    For each column index, join the non-empty sanitized cells.
    """
    if not header_rows:
        return []
    num_cols = max(len(row) for row in header_rows)
    combined = []
    for col in range(num_cols):
        parts = []
        for row in header_rows:
            if col < len(row):
                cell = row[col]
                if cell and sanitize_string(cell) != "":
                    parts.append(sanitize_string(cell))
        combined.append(" ".join(parts).strip())
    return combined

def extract_consulting_firms_table(pdf_url: str) -> Optional[List[Dict]]:
    # Check cache first
    cached_results = get_cached_results(pdf_url)
    if cached_results is not None:
        print(f"Using cached results for {pdf_url}")
        return cached_results
    
    print(f"Processing PDF: {pdf_url}")

    try:
        # Single streaming download with retry, timeout and a size cap enforced
        # as bytes arrive. The previous requests.head() check was useless: the
        # URL 302-redirects, so it always read content-length 143 from the
        # redirect body and the 50MB guard could never fire.
        content = http_client.download(
            pdf_url, timeout=http_client.PDF_TIMEOUT, max_bytes=MAX_PDF_SIZE
        )
        if content is None:
            # Only reachable when PP_MAX_PDF_MB is set; by default there is no cap.
            print(f"Skipping large PDF: {pdf_url} (exceeds {MAX_PDF_SIZE/(1024*1024):.0f}MB limit)")
            save_to_cache(pdf_url, [])
            return []

        pending_rows = []
        in_consulting_firms_section = False
        current_headers = None

        with pdfplumber.open(BytesIO(content)) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                # pdfplumber caches every parsed object per page. On a
                # 3,000-page plan that grows without bound, so release each
                # page once its tables have been read.
                page.flush_cache()
                for table in tables:
                    if not table or len(table) < 2:
                        continue
                    
                    df = pd.DataFrame(table)
                    # DataFrame.applymap is deprecated in pandas 2.1+; .map is
                    # the elementwise equivalent.
                    _elementwise = getattr(df, "map", None) or df.applymap
                    df = _elementwise(lambda x: sanitize_string(x) if x is not None else x)
                    
                    # Check for section start
                    first_row = df.iloc[0].tolist()
                    if any(cell and "consulting firms" in str(cell).lower() for cell in first_row):
                        in_consulting_firms_section = True
                        # Process headers
                        header_rows = df.iloc[1:4].values.tolist()
                        current_headers = combine_header_rows(header_rows)
                        data = df.iloc[4:].copy()
                        data.columns = current_headers
                    elif in_consulting_firms_section:
                        # Check if this is a continuation of the previous table
                        if current_headers and len(current_headers) == len(df.columns):
                            data = df.copy()
                            data.columns = current_headers
                        else:
                            # New section started
                            in_consulting_firms_section = False
                            continue
                    else:
                        continue

                    # Clean data
                    data = data.replace('', pd.NA).dropna(how='all')
                    data = data.dropna(axis=1, how='all')
                    
                    # Build column mapping with improved pattern matching
                    header_mapping = {}
                    for col in data.columns:
                        col_lower = col.lower().replace(" ", "")
                        if 'activityreference' in col_lower or 'activityref' in col_lower or 'description' in col_lower:
                            header_mapping[col] = 'activity_reference_no'
                        elif any(x in col_lower for x in ['loan', 'credit', 'loancredit']):
                            header_mapping[col] = 'loan_credit_no'
                        elif 'component' in col_lower:
                            header_mapping[col] = 'component'
                        elif 'reviewtype' in col_lower:
                            header_mapping[col] = 'review_type'
                        elif 'method' in col_lower and 'market' not in col_lower:
                            header_mapping[col] = 'method'
                        elif ('market' in col_lower and 'approach' in col_lower) or 'marketapproach' in col_lower:
                            header_mapping[col] = 'market_approach'
                        elif 'processstatus' in col_lower:
                            header_mapping[col] = 'process_status'
                        elif 'estimated' in col_lower:
                            header_mapping[col] = 'estimated_amount'
                        elif 'actualamount' in col_lower:
                            header_mapping[col] = 'actual_amount'
                        elif 'contracttype' in col_lower:
                            header_mapping[col] = 'contract_type'
                    
                    # Add timeline column mappings
                    timeline_mapping = extract_timeline_columns(current_headers)
                    header_mapping.update(timeline_mapping)
                    
                    # Rename columns using the mapping
                    data = data.rename(columns=header_mapping)

                    # Some PDFs produce two columns that map to the same field
                    # (e.g. a split/merged header cell). Duplicate names make
                    # data[key] and row[key] return a Series instead of a
                    # scalar, which blows up with "The truth value of a Series
                    # is ambiguous" and loses the whole document. Keep the
                    # first occurrence of each column.
                    data = data.loc[:, ~data.columns.duplicated()]
                    
                    # Filter for pending implementation status
                    if "process_status" in data.columns:
                        # mask = data["process_status"].str.replace(" ", "").str.lower() == "pendingimplementation"
                        # New approach: First fix the text with wordninja for more reliable matching
                        data["process_status_fixed"] = data["process_status"].apply(
                            lambda x: fix_distorted_text(x) if isinstance(x, str) else x)
                        # na=False is required: without it, empty/NaN cells make
                        # str.contains return NaN, the mask stops being boolean,
                        # and the whole PDF fails with "Cannot mask with
                        # non-boolean array containing NA / NaN values" - losing
                        # every row in that document.
                        mask = data["process_status_fixed"].str.lower().str.contains(
                            "pending implementation", na=False
                        )
                        filtered_data = data[mask].copy()
                        
                        if not filtered_data.empty:
                            filtered_data = filtered_data.replace({'': None, 'nan': None})
                            
                            for _, row in filtered_data.iterrows():
                                row_dict = {}
                                for internal_key in INTERNAL_COLUMNS:
                                    csv_key = COLUMN_MAPPING[internal_key]
                                    if internal_key in data.columns:
                                        value = str(row[internal_key]) if pd.notnull(row[internal_key]) else ""
                                        # For the description, clean up the string further

                                        if internal_key == "activity_reference_no":
                                            # First clean the description (extract text after last slash)
                                            value = clean_description(value)
                                            # Then apply fix_distorted_text to fix spacing issues
                                            value = fix_distorted_text(value)
                                        # Apply wordninja to specific columns that are known to have spacing issues
                                        elif internal_key in ['activity_reference_no', 'component', 'method', 'market_approach', 'process_status']:
                                            value = fix_distorted_text(value)
                                        else:
                                            value = sanitize_string(value)
                                        
                                        row_dict[csv_key] = value
                                    else:
                                        row_dict[csv_key] = ""
                                pending_rows.append(row_dict)
        
        # Save results to cache before returning
        save_to_cache(pdf_url, pending_rows)
        return pending_rows
    
    except Exception as e:
        print(f"Error processing PDF {pdf_url}: {str(e)}")
        return None

def setup_csv_file():
    """
    Create or verify the CSV file with headers.
    """
    csv_path = OUTPUT_CSV
    if not os.path.exists(csv_path):
        df = pd.DataFrame(columns=CSV_COLUMNS)
        df.to_csv(csv_path, index=False)
    return csv_path

def append_to_csv(rows: List[Dict], csv_path: str):
    """
    Append new rows to the CSV file.
    """
    if not rows:
        return
    try:
        new_df = pd.DataFrame(rows)
        # Ensure all required columns exist
        for col in CSV_COLUMNS:
            if col not in new_df.columns:
                new_df[col] = ""
        new_df = new_df[CSV_COLUMNS]
        new_df.to_csv(csv_path, mode='a', header=False, index=False)
    except Exception as e:
        print(f"Error appending to CSV: {str(e)}")

def load_progress(filename: str = PROGRESS_FILE) -> Dict:
    """
    Load previous extraction progress.
    """
    if os.path.exists(filename):
        with open(filename, 'r') as f:
            return json.load(f)
    return {"processed_projects": [], "last_processed_date": None}

def save_progress(progress: Dict, filename: str = PROGRESS_FILE):
    """
    Save extraction progress.
    """
    progress["last_processed_date"] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    try:
        with open(filename, 'w') as f:
            json.dump(progress, f)
    except PermissionError:
        print(f"Warning: Could not save progress - file {filename} is in use. Continuing execution...")
        # Just continue without saving progress this time


def _extract_doc_task(task):
    """
    Worker: download and parse one procurement-plan PDF.

    Runs in a separate process (see PARSE_WORKERS) because pdfplumber parsing
    is CPU-bound Python and the GIL prevents threads from parallelising it.
    Must stay a module-level function so it can be pickled to the workers.

    Returns (project_id, rows, ok).
    """
    doc, project_id, project_name = task
    pdf_url = doc.get('pdfurl')
    if not pdf_url:
        return project_id, [], True

    rows = extract_consulting_firms_table(pdf_url)

    # None means the download/parse failed; [] means no matching rows.
    if rows is None:
        return project_id, [], False

    for row in rows:
        row.update({
            COLUMN_MAPPING['project_id']: project_id,
            COLUMN_MAPPING['project_name']: project_name,
            COLUMN_MAPPING['doc_id']: doc.get('id', ''),
            COLUMN_MAPPING['doc_date']: format_date(doc.get('docdt', '')),
            COLUMN_MAPPING['pdf_url']: pdf_url
        })
    return project_id, rows, True


def process_pdf_document(doc, project_id, project_name, csv_path=None):
    """
    Process a single PDF document and extract data.
    Kept for direct/standalone use; returns (rows, ok).
    """
    _, rows, ok = _extract_doc_task((doc, project_id, project_name))
    return rows, ok


def process_all(projects_to_process, all_documents, csv_path, progress,
                failed_ids, executor, checkpoint_every=BATCH_SIZE):
    """
    Process every project's procurement-plan PDFs through ONE shared pool,
    with no per-batch barrier.

    Every PDF is submitted up front, so a worker that finishes early immediately
    pulls the next PDF instead of idling at a batch boundary, and a very large
    PDF starts near the beginning and parses alongside all the others rather
    than being tacked on at the end. This makes the wall-clock independent of
    where big PDFs happen to fall in the project list.

    A project is recorded as processed only once ALL of its PDFs have completed
    successfully; if any of them fail it goes to failed_ids for retry. Progress
    is checkpointed every `checkpoint_every` completed projects so a crash can
    still resume.
    """
    # Per-project accounting: how many PDFs are still outstanding, and whether
    # every one seen so far succeeded.
    remaining = {}
    status = {}
    tasks = []
    for project in projects_to_process:
        pid = project['id']
        status[pid] = True
        project_docs = all_documents.get(pid) or {}
        pp_docs = [d for d in project_docs.get('documents', [])
                   if d.get('docty') == 'Procurement Plan']
        remaining[pid] = len(pp_docs)
        for doc in pp_docs:
            tasks.append((doc, pid, project.get('name', '')))

    total_rows = 0
    completed_projects = 0

    def finish_project(pid):
        nonlocal completed_projects
        if status[pid]:
            progress["processed_projects"].append(pid)
        else:
            failed_ids.append(pid)
        completed_projects += 1
        if completed_projects % checkpoint_every == 0:
            save_progress(progress)
            print(f"Progress: {completed_projects}/{len(projects_to_process)} "
                  f"projects done - {total_rows} rows so far")

    # Projects with no procurement plan are complete immediately (success).
    for pid, count in remaining.items():
        if count == 0:
            finish_project(pid)

    if not tasks:
        save_progress(progress)
        return total_rows

    def handle(pid, rows, ok):
        nonlocal total_rows
        if rows:
            append_to_csv(rows, csv_path)
            total_rows += len(rows)
        if not ok:
            status[pid] = False
        remaining[pid] -= 1
        if remaining[pid] == 0:
            finish_project(pid)

    if executor is None:
        # Serial fallback (used only if a process pool cannot be created).
        for task in tasks:
            pid, rows, ok = _extract_doc_task(task)
            handle(pid, rows, ok)
    else:
        future_to_pid = {executor.submit(_extract_doc_task, t): t[1] for t in tasks}
        for future in concurrent.futures.as_completed(future_to_pid):
            submitted_pid = future_to_pid[future]
            try:
                pid, rows, ok = future.result()
            except Exception as e:
                print(f"Worker failed for project {submitted_pid}: {e}")
                handle(submitted_pid, [], False)
                continue
            handle(pid, rows, ok)

    save_progress(progress)
    return total_rows


def save_failed(failed_ids):
    """Record projects that failed so they can be inspected or retried."""
    try:
        with open(FAILED_FILE, 'w') as f:
            json.dump(sorted(set(failed_ids)), f, indent=2)
    except Exception as e:
        print(f"Could not write {FAILED_FILE}: {e}")


def main():
    csv_path = setup_csv_file()
    progress = load_progress()

    setup_cache()  # Initialize cache directory

    # Load projects and documents from cache
    if not os.path.exists(PROJECTS_FILE) or not os.path.exists(DOCUMENTS_FILE):
        print("Error: Cache files not found. Run unified_fetch.py first.")
        return 1

    with open(PROJECTS_FILE, 'r') as f:
        projects = json.load(f)

    with open(DOCUMENTS_FILE, 'r') as f:
        all_documents = json.load(f)

    print(f"Loaded {len(projects)} projects and documents for {len(all_documents)} projects from cache")

    already_done = set(progress["processed_projects"])
    projects_to_process = [p for p in projects if p['id'] not in already_done]
    print(f"Remaining projects to process: {len(projects_to_process)}")
    print(f"Parsing with {PARSE_WORKERS} worker processes")

    failed_ids = []
    total_rows = 0
    executor = None

    try:
        try:
            # One pool for the whole run: process startup on Windows is costly,
            # so it must not be paid per batch.
            executor = concurrent.futures.ProcessPoolExecutor(max_workers=PARSE_WORKERS)
        except Exception as e:
            print(f"Could not start worker processes ({e}); falling back to serial parsing.")
            executor = None

        # Single barrier-free pass over every PDF (see process_all).
        total_rows += process_all(
            projects_to_process, all_documents, csv_path, progress, failed_ids, executor
        )
        print(f"\nMain pass complete - {total_rows} rows so far")

        # Automatically retry anything that failed, before declaring the run
        # complete. Most failures are transient network errors that succeed on
        # a second attempt; whatever survives all rounds is a real problem
        # (e.g. a 404 for a PDF the World Bank has removed).
        by_id = {p['id']: p for p in projects_to_process}
        for attempt in range(1, FINAL_RETRY_ROUNDS + 1):
            still_failed = sorted(set(failed_ids))
            if not still_failed:
                break

            retry_projects = [by_id[pid] for pid in still_failed if pid in by_id]
            if not retry_projects:
                break

            print(f"\nRetry round {attempt}/{FINAL_RETRY_ROUNDS} for "
                  f"{len(retry_projects)} failed project(s): {', '.join(still_failed[:10])}"
                  + (" ..." if len(still_failed) > 10 else ""))
            time.sleep(RETRY_BACKOFF * attempt)

            # process_all re-populates failed_ids with whatever fails again.
            failed_ids.clear()
            recovered_rows = process_all(
                retry_projects, all_documents, csv_path, progress, failed_ids, executor
            )
            total_rows += recovered_rows
            recovered = len(retry_projects) - len(set(failed_ids))
            print(f"Retry round {attempt}: recovered {recovered}/{len(retry_projects)} "
                  f"project(s), +{recovered_rows} rows")

        print(f"\nExtraction complete. Results saved to {csv_path}")

    except KeyboardInterrupt:
        print("\nProcess interrupted by user. Progress has been saved.")
        save_progress(progress)
        save_failed(failed_ids)
        return 1
    except Exception as e:
        print(f"\nAn error occurred: {str(e)}")
        save_progress(progress)
        save_failed(failed_ids)
        return 1
    finally:
        if executor is not None:
            executor.shutdown(wait=True)

    save_progress(progress)
    if failed_ids:
        save_failed(failed_ids)
        print(f"WARNING: {len(set(failed_ids))} projects failed and were NOT marked processed. "
              f"Re-run this script to retry them. See {FAILED_FILE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
