import os
import pandas as pd
import requests
from io import BytesIO
import pdfplumber
import json
from typing import Dict, List, Optional
from datetime import datetime
from project_list_active_pipeline import fetch_worldbank_projects
from document_list_latest_document import fetch_project_documents
from run_worldbank_pipeline import get_output_directory
import concurrent.futures
import wordninja

# Constants (add these to existing constants)
DATA_CACHE_DIR = "data_cache"
PROJECTS_FILE = os.path.join(DATA_CACHE_DIR, "all_projects.json")
DOCUMENTS_FILE = os.path.join(DATA_CACHE_DIR, "all_documents.json")

# Constants
current_date = datetime.now().strftime("%d%m%Y")
output_dir = get_output_directory()
OUTPUT_CSV = os.path.join(output_dir, f"pending_implementation_records_{current_date}.csv")
PROGRESS_FILE = "pp_extraction_progress.json"
PDF_CACHE_DIR = "pp_pdf_cache"

PDF_CACHE_EXPIRY = 86400 * 7  # 7 days in seconds
MAX_PDF_SIZE = 50 * 1024 * 1024  # 50MB in bytes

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
BATCH_SIZE = 10  # Number of projects to process in a batch
MAX_WORKERS = 5  # Maximum number of concurrent workers for PDF processing

import hashlib
import pickle
import time

def get_cache_key(pdf_url):
    """Generate a unique cache key for a PDF URL"""
    return hashlib.md5(pdf_url.encode()).hexdigest()

def setup_cache():
    """Create cache directory if it doesn't exist"""
    os.makedirs(PDF_CACHE_DIR, exist_ok=True)

def get_cached_results(pdf_url):
    """Try to get cached results for a PDF URL"""
    cache_key = get_cache_key(pdf_url)
    cache_file = os.path.join(PDF_CACHE_DIR, f"{cache_key}.pkl")
    
    # Check if cache file exists and is not expired
    if os.path.exists(cache_file):
        file_age = time.time() - os.path.getmtime(cache_file)
        if file_age < PDF_CACHE_EXPIRY:
            try:
                with open(cache_file, 'rb') as f:
                    return pickle.load(f)
            except Exception as e:
                print(f"Error reading cache for {pdf_url}: {e}")
    
    return None

def save_to_cache(pdf_url, results):
    """Save results to cache"""
    if results is None:
        return
        
    cache_key = get_cache_key(pdf_url)
    cache_file = os.path.join(PDF_CACHE_DIR, f"{cache_key}.pkl")
    
    try:
        with open(cache_file, 'wb') as f:
            pickle.dump(results, f)
    except Exception as e:
        print(f"Error saving to cache for {pdf_url}: {e}")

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
        # Get the file size before downloading the entire content
        response = requests.head(pdf_url)
        if 'content-length' in response.headers:
            file_size = int(response.headers['content-length'])
            if file_size > MAX_PDF_SIZE:
                print(f"Skipping large PDF: {pdf_url}, size: {file_size/(1024*1024):.2f}MB (exceeds {MAX_PDF_SIZE/(1024*1024)}MB limit)")
                return None
            
        # If size is acceptable or couldn't be determined, proceed with download
        response = requests.get(pdf_url)
        response.raise_for_status()
        pending_rows = []
        in_consulting_firms_section = False
        current_headers = None
        
        with pdfplumber.open(BytesIO(response.content)) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                for table in tables:
                    if not table or len(table) < 2:
                        continue
                    
                    df = pd.DataFrame(table)
                    df = df.applymap(lambda x: sanitize_string(x) if x is not None else x)
                    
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
                    
                    # Filter for pending implementation status
                    if "process_status" in data.columns:
                        # mask = data["process_status"].str.replace(" ", "").str.lower() == "pendingimplementation"
                        # New approach: First fix the text with wordninja for more reliable matching
                        data["process_status_fixed"] = data["process_status"].apply(
                            lambda x: fix_distorted_text(x) if isinstance(x, str) else x)
                        mask = data["process_status_fixed"].str.lower().str.contains("pending implementation")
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

def process_pdf_document(doc, project_id, project_name, csv_path):
    """
    Process a single PDF document and extract data.
    """
    pdf_url = doc['pdfurl']
    if not pdf_url:
        return []
    
    print(f"Extracting data from {pdf_url}")
    pending_rows = extract_consulting_firms_table(pdf_url)
    if pending_rows:
        for row in pending_rows:
            row.update({
                COLUMN_MAPPING['project_id']: project_id,
                COLUMN_MAPPING['project_name']: project_name,
                COLUMN_MAPPING['doc_id']: doc['id'],
                COLUMN_MAPPING['doc_date']: format_date(doc['docdt']),
                COLUMN_MAPPING['pdf_url']: pdf_url
            })
        return pending_rows
    return []

def process_project(project, csv_path, lock):
    """
    Process a single project, fetching its documents and extracting data.
    """
    project_id = project['id']
    project_name = project['name']
    print(f"Processing project: {project_id}")
    
    try:
        project_docs = fetch_project_documents(project)
        if not project_docs or not project_docs.get('documents'):
            return project_id, []
        
        # Process only procurement plan documents
        pp_docs = [doc for doc in project_docs['documents'] if doc['docty'] == 'Procurement Plan']
        all_rows = []
        
        # Process PDF documents in parallel
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            future_to_doc = {
                executor.submit(process_pdf_document, doc, project_id, project_name, csv_path): doc
                for doc in pp_docs
            }
            
            for future in concurrent.futures.as_completed(future_to_doc):
                rows = future.result()
                if rows:
                    all_rows.extend(rows)
        
        # Append all rows to CSV with lock to prevent race conditions
        if all_rows:
            with lock:
                append_to_csv(all_rows, csv_path)
                
        return project_id, all_rows
    
    except Exception as e:
        print(f"Error processing project {project_id}: {str(e)}")
        return project_id, []

def process_batch(batch_projects, csv_path, progress):
    """
    Process a batch of projects in parallel.
    """
    import threading
    lock = threading.Lock()
    successful_projects = []
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=BATCH_SIZE) as executor:
        future_to_project = {
            executor.submit(process_project, project, csv_path, lock): project
            for project in batch_projects
        }
        
        for future in concurrent.futures.as_completed(future_to_project):
            project_id, rows = future.result()
            successful_projects.append(project_id)
            
            # Update progress after each project
            with lock:
                progress["processed_projects"].append(project_id)
                save_progress(progress)
    
    return successful_projects

#new main function with faster processing
def main():
    csv_path = setup_csv_file()
    progress = load_progress()

    setup_cache()  # Initialize cache directory
    
    # Load projects and documents from cache
    if not os.path.exists(PROJECTS_FILE) or not os.path.exists(DOCUMENTS_FILE):
        print("Error: Cache files not found. Run unified_fetch.py first.")
        return
    
    with open(PROJECTS_FILE, 'r') as f:
        projects = json.load(f)
    
    with open(DOCUMENTS_FILE, 'r') as f:
        all_documents = json.load(f)
    
    print(f"Loaded {len(projects)} projects and documents for {len(all_documents)} projects from cache")
    
    # Filter out already processed projects
    projects_to_process = [p for p in projects if p['id'] not in progress["processed_projects"]]
    remaining_projects = len(projects_to_process)
    print(f"Remaining projects to process: {remaining_projects}")
    
    try:
        # Process projects in batches
        for i in range(0, len(projects_to_process), BATCH_SIZE):
            batch = projects_to_process[i:i + BATCH_SIZE]
            batch_num = i // BATCH_SIZE + 1
            total_batches = (len(projects_to_process) + BATCH_SIZE - 1) // BATCH_SIZE
            
            print(f"\nProcessing batch {batch_num}/{total_batches} ({len(batch)} projects)")
            
            # Modify this part to use cached documents instead of fetching
            for project in batch:
                project_id = project['id']
                project_docs = all_documents.get(project_id, {})
                
                if not project_docs:
                    continue
                
                # Extract PP documents
                pp_docs = [doc for doc in project_docs.get('documents', []) 
                          if doc.get('docty') == 'Procurement Plan']
                
                all_rows = []
                
                # Process PDF documents in parallel
                with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                    future_to_doc = {
                        executor.submit(process_pdf_document, doc, project_id, project['name'], csv_path): doc
                        for doc in pp_docs
                    }
                    
                    for future in concurrent.futures.as_completed(future_to_doc):
                        rows = future.result()
                        if rows:
                            all_rows.extend(rows)
                
                # Append all rows to CSV
                if all_rows:
                    append_to_csv(all_rows, csv_path)
                
                # Update progress
                progress["processed_projects"].append(project_id)
                save_progress(progress)
            
            print(f"Completed batch {batch_num}/{total_batches}")
        
        print(f"\nExtraction complete. Results saved to {csv_path}")
    
    except KeyboardInterrupt:
        print("\nProcess interrupted by user. Progress has been saved.")
        save_progress(progress)
    except Exception as e:
        print(f"\nAn error occurred: {str(e)}")
        save_progress(progress)

if __name__ == "__main__":
    main()