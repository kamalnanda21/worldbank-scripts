import csv
import json
import os
import sys
import time
import concurrent.futures
from typing import Dict, List
from run_worldbank_pipeline import get_output_directory, get_run_date, progress_file

import http_client
import disk_cache

# Constants (add these)
DATA_CACHE_DIR = "data_cache"
PROJECTS_FILE = os.path.join(DATA_CACHE_DIR, "all_projects.json")
DOCUMENTS_FILE = os.path.join(DATA_CACHE_DIR, "all_documents.json")

# Constants for optimization
MAX_WORKERS = 16  # Maximum number of concurrent workers (network-bound)
PROGRESS_UPDATE_FREQUENCY = 50  # Update progress file every N projects
REQUEST_TIMEOUT = 60  # Timeout for HTTP requests in seconds
METADATA_ROWS = 500  # Page size when bulk-fetching project metadata

# Failed projects are retried automatically before the run reports success.
FINAL_RETRY_ROUNDS = 2
RETRY_BACKOFF = 5  # seconds, multiplied by the round number

# Implementing-agency extraction reads the PID PDF; cache the parsed result so
# repeat runs do not re-download and re-parse ~1.5k PDFs every time.
PID_CACHE_DIR = "pid_pdf_cache"
PID_CACHE_EXPIRY = 86400 * 7  # 7 days
MAX_PDF_SIZE = 50 * 1024 * 1024  # 50MB

BASE_URL = "https://search.worldbank.org/api/v3/projects"

FIELDNAMES = [
    'Project ID', 'Region', 'Country', 'Project Status', 'Project Name',
    'Project Development Objective', 'Implementing Agency', 'Implementing Agencies Contact',
    'Consulting Services Required', 'Project URL',
    'PID URL', 'PID Date', 'PP URL', 'PP Date', 'PAD URL', 'PAD Date',
    'Last Stage Reached', 'Team Leader', 'Borrower', 'Approval Date',
    'Total Project Cost', 'Fiscal Year', 'Commitment Amount', 'Last Update Date', 'Closing Date'
]


def format_date(date_str: str) -> str:
    """Format date string to YYYY-MM-DD"""
    if not date_str or date_str == 'N/A':
        return 'N/A'
    return date_str.split('T')[0] if 'T' in date_str else date_str


def _progress_path() -> str:
    """Run-dated progress file, so a new day starts clean."""
    return progress_file("metadata_progress")


def save_progress(processed_ids: List[str]):
    """Save processed project IDs to a JSON file."""
    try:
        with open(_progress_path(), 'w', encoding='utf-8') as f:
            json.dump({'processed_ids': processed_ids}, f, indent=4)
    except PermissionError:
        print(f"Warning: could not write {_progress_path()} (file in use). Continuing...")


def load_progress() -> List[str]:
    """Load processed project IDs from a JSON file."""
    path = _progress_path()
    if os.path.exists(path):
        with open(path, 'r', encoding='utf-8') as f:
            data = json.load(f)
            return data.get('processed_ids', [])
    return []


def get_existing_records(filename: str) -> List[str]:
    """Get list of project IDs from existing CSV file."""
    if not os.path.exists(filename):
        return []

    processed_ids = []
    try:
        with open(filename, 'r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            processed_ids = [row['Project ID'] for row in reader]
    except Exception as e:
        print(f"Error reading existing CSV: {e}")
    return processed_ids


def prefetch_project_metadata(status_filters: List[str] = ['Pipeline', 'Active']) -> Dict[str, Dict]:
    """
    Bulk-fetch full metadata (fl=*) for all matching projects.

    Replaces one API call per project (~2.8k calls) with a handful of paged
    requests. Returns {project_id: raw_api_record}.
    """
    print("Prefetching project metadata in bulk...")
    start = time.time()

    index: Dict[str, Dict] = {}
    params = {
        'format': 'json',
        'rows': METADATA_ROWS,
        'fl': '*',
        'apilang': 'en',
        'status_exact': '^'.join(status_filters),
    }

    offset = 0
    total_results = None
    while True:
        data = http_client.get_json(
            BASE_URL,
            params=dict(params, os=offset),
            timeout=REQUEST_TIMEOUT * 2,
            context=f"metadata offset={offset}",
        )
        projects = data.get('projects', {})
        if not projects:
            break

        for pid, record in projects.items():
            # Skip the 'facets' entry that rides along with the records.
            if isinstance(record, dict):
                index[pid] = record

        if total_results is None:
            total_results = int(data.get('total', '0') or 0)

        offset += METADATA_ROWS
        if not total_results or offset >= total_results:
            break

    print(f"Prefetched metadata for {len(index)} projects in {time.time() - start:.1f}s")
    return index


def fetch_single_project_metadata(project_id: str) -> Dict:
    """
    Fallback for a project missing from the bulk index.
    Returns the raw API record, or {} when unavailable.
    """
    try:
        data = http_client.get_json(
            BASE_URL,
            params={'format': 'json', 'fl': '*', 'id': project_id, 'apilang': 'en'},
            timeout=REQUEST_TIMEOUT,
            context=f"metadata for {project_id}",
        )
        projects = data.get('projects') or {}
        record = projects.get(project_id, {})
        return record if isinstance(record, dict) else {}
    except Exception as e:
        print(f"Error fetching metadata for project {project_id}: {e}")
        return {}


def get_implementing_agencies(pid_url: str) -> str:
    """
    Extract implementing agencies from a PID PDF, using a disk cache.

    Returns the '; '-joined agency string, or 'N/A'. Cached per PDF URL so the
    download and parse happen once per week instead of once per run.
    """
    if not pid_url or pid_url == 'N/A':
        return 'N/A'

    cached = disk_cache.load(PID_CACHE_DIR, pid_url, expiry=PID_CACHE_EXPIRY)
    if cached is not None:
        return cached

    result = 'N/A'
    try:
        from pid_pdf_extract import extract_implementing_agencies

        pdf_content = http_client.download(pid_url, max_bytes=MAX_PDF_SIZE)
        if pdf_content is None:
            print(f"Skipping oversized PID PDF: {pid_url}")
        else:
            agencies = extract_implementing_agencies(pdf_content)
            if agencies:
                result = '; '.join(agencies)
        # Cache successes and confirmed-empty results alike; only genuine
        # errors below are left uncached so they get retried next run.
        disk_cache.save(PID_CACHE_DIR, pid_url, result)
    except Exception as e:
        print(f"Error extracting implementing agencies from {pid_url}: {e}")

    return result


def build_project_record(project: Dict, project_docs: Dict, metadata: Dict) -> Dict:
    """
    Assemble one CSV row from the cached project, its cached documents and the
    prefetched API metadata. Field names and defaults match the original output.
    """
    project_id = project['id']

    record = {field: 'N/A' for field in FIELDNAMES}
    record['Project ID'] = project_id
    record['Project Status'] = project.get('status', 'N/A')
    record['Project Name'] = project.get('name', 'N/A')

    # Document URLs and dates from the cached document list
    if project_docs and 'documents' in project_docs:
        for doc in project_docs['documents']:
            if doc['docty'] == 'Project Information Document':
                record['PID URL'] = doc['pdfurl']
                record['PID Date'] = format_date(doc['docdt']) if doc.get('docdt') else 'N/A'
            elif doc['docty'] == 'Procurement Plan':
                record['PP URL'] = doc['pdfurl']
                record['PP Date'] = format_date(doc['docdt']) if doc.get('docdt') else 'N/A'
            elif doc['docty'] == 'Project Appraisal Document':
                record['PAD URL'] = doc['pdfurl']
                record['PAD Date'] = format_date(doc['docdt']) if doc.get('docdt') else 'N/A'

    if metadata:
        # Matches the original exactly: join when the API returns a list,
        # otherwise pass the value straight through.
        raw_leads = metadata.get('teamleadname')
        if isinstance(raw_leads, list):
            team_leaders = ', '.join(raw_leads)
        else:
            team_leaders = metadata.get('teamleadname', 'N/A')

        # Note: 'Project Status' and 'Project Name' intentionally keep the
        # values from the cached project list, as the original did.
        record.update({
            'Region': metadata.get('regionname', 'N/A'),
            'Country': metadata.get('countryshortname', 'N/A'),
            'Project Development Objective': metadata.get('pdo', 'N/A').replace('\n', '') if metadata.get('pdo') else 'N/A',
            'Implementing Agency': metadata.get('impagency', 'N/A'),
            'Consulting Services Required': metadata.get('cons_serv_reqd_ind', 'N/A'),
            'Project URL': f"https://projects.worldbank.org/en/projects-operations/project-detail/{project_id}",
            'Last Stage Reached': metadata.get('last_stage_reached_name', 'N/A'),
            'Team Leader': team_leaders,
            'Borrower': metadata.get('borrower', 'N/A'),
            'Approval Date': format_date(metadata.get('boardapprovaldate', 'N/A')),
            'Total Project Cost': metadata.get('curr_project_cost', 'N/A'),
            'Fiscal Year': metadata.get('fiscalyear', 'N/A'),
            'Commitment Amount': metadata.get('curr_total_commitment', 'N/A'),
            'Last Update Date': format_date(metadata.get('proj_last_upd_date', 'N/A')),
            'Closing Date': format_date(metadata.get('closingdate', 'N/A')),
        })
    else:
        record['Project URL'] = f"https://projects.worldbank.org/en/projects-operations/project-detail/{project_id}"

    # Implementing agency contacts come from the PID PDF (cached).
    record['Implementing Agencies Contact'] = get_implementing_agencies(record['PID URL'])

    return record


def process_project(project: Dict, all_documents: Dict, metadata_index: Dict) -> Dict:
    """Build one project's row, falling back to a single API call if needed."""
    project_id = project['id']
    metadata = metadata_index.get(project_id)
    if metadata is None:
        metadata = fetch_single_project_metadata(project_id)
    project_docs = all_documents.get(project_id, {})
    return build_project_record(project, project_docs, metadata)


def process_and_save_projects(filename: str = None):
    """
    Process projects and save them to CSV with progress tracking.
    """
    if filename is None:
        output_dir = get_output_directory()
        filename = os.path.join(output_dir, f"worldbank_projects_metadata_{get_run_date()}.csv")

    disk_cache.setup(PID_CACHE_DIR)

    # Load previously processed IDs
    processed_ids = set(load_progress())
    processed_ids.update(get_existing_records(filename))

    # Load projects and documents from cache
    if not os.path.exists(PROJECTS_FILE) or not os.path.exists(DOCUMENTS_FILE):
        print("Error: Cache files not found. Run unified_fetch.py first.")
        return 1

    with open(PROJECTS_FILE, 'r') as f:
        project_list = json.load(f)

    with open(DOCUMENTS_FILE, 'r') as f:
        all_documents = json.load(f)

    if not project_list:
        print("No projects found")
        return 1

    remaining_projects = [p for p in project_list if p['id'] not in processed_ids]

    print(f"Found {len(project_list)} total projects.")
    print(f"Already processed: {len(processed_ids)} projects")
    print(f"Remaining to process: {len(remaining_projects)} projects")

    if not remaining_projects:
        print("All projects have been processed!")
        return 0

    # One bulk fetch replaces one API call per project.
    try:
        metadata_index = prefetch_project_metadata()
    except Exception as e:
        print(f"Bulk metadata prefetch failed ({e}); falling back to per-project calls.")
        metadata_index = {}

    failed_ids: List[str] = []

    try:
        file_exists = os.path.exists(filename) and os.path.getsize(filename) > 0
        mode = 'a' if file_exists else 'w'

        with open(filename, mode, newline='', encoding='utf-8') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=FIELDNAMES)
            if not file_exists:
                writer.writeheader()

            total_processed = 0
            update_counter = 0

            # A single pool over every remaining project: no per-batch barrier,
            # so a slow project never stalls the ones behind it.
            with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                future_to_project = {
                    executor.submit(process_project, project, all_documents, metadata_index): project['id']
                    for project in remaining_projects
                }

                for future in concurrent.futures.as_completed(future_to_project):
                    project_id = future_to_project[future]
                    try:
                        details = future.result()
                    except Exception as e:
                        print(f"Error processing project {project_id}: {e}")
                        failed_ids.append(project_id)
                        continue

                    if not details:
                        failed_ids.append(project_id)
                        continue

                    # Rows are written from this thread only, so the CSV stays
                    # consistent without a lock.
                    writer.writerow(details)
                    processed_ids.add(project_id)
                    total_processed += 1
                    update_counter += 1

                    if update_counter >= PROGRESS_UPDATE_FREQUENCY:
                        csvfile.flush()
                        save_progress(list(processed_ids))
                        update_counter = 0
                        print(f"Progress: {total_processed}/{len(remaining_projects)} projects processed")

            # Retry failures before finishing: most are transient network
            # errors that succeed on a second attempt.
            by_id = {p['id']: p for p in remaining_projects}
            for attempt in range(1, FINAL_RETRY_ROUNDS + 1):
                still_failed = sorted(set(failed_ids))
                retry_projects = [by_id[pid] for pid in still_failed if pid in by_id]
                if not retry_projects:
                    break

                print(f"Retry round {attempt}/{FINAL_RETRY_ROUNDS} for "
                      f"{len(retry_projects)} failed project(s): {', '.join(still_failed[:10])}"
                      + (" ..." if len(still_failed) > 10 else ""))
                time.sleep(RETRY_BACKOFF * attempt)
                failed_ids.clear()

                with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                    retry_futures = {
                        executor.submit(process_project, project, all_documents, metadata_index): project['id']
                        for project in retry_projects
                    }
                    for future in concurrent.futures.as_completed(retry_futures):
                        project_id = retry_futures[future]
                        try:
                            details = future.result()
                        except Exception as e:
                            print(f"Error processing project {project_id}: {e}")
                            failed_ids.append(project_id)
                            continue
                        if not details:
                            failed_ids.append(project_id)
                            continue
                        writer.writerow(details)
                        processed_ids.add(project_id)
                        total_processed += 1

                recovered = len(retry_projects) - len(set(failed_ids))
                print(f"Retry round {attempt}: recovered {recovered}/{len(retry_projects)} project(s)")

            csvfile.flush()

        print(f"Successfully completed processing and saving {total_processed} projects to {filename}")
        if failed_ids:
            print(f"WARNING: {len(failed_ids)} projects failed after {FINAL_RETRY_ROUNDS} retry "
                  f"rounds and were NOT written: {', '.join(sorted(set(failed_ids))[:20])}"
                  + (" ..." if len(set(failed_ids)) > 20 else ""))
    except Exception as e:
        print(f"Error during processing and saving: {e}")
        return 1
    finally:
        # Save final progress even if there was an error
        save_progress(list(processed_ids))

    return 0


if __name__ == "__main__":
    sys.exit(process_and_save_projects())
