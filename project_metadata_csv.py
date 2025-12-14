import requests
import csv
import json
import os
import time
import concurrent.futures
from datetime import datetime
from typing import Dict, List, Set
from project_list_active_pipeline import fetch_worldbank_projects
from run_worldbank_pipeline import get_output_directory

# Constants (add these)
DATA_CACHE_DIR = "data_cache"
PROJECTS_FILE = os.path.join(DATA_CACHE_DIR, "all_projects.json")
DOCUMENTS_FILE = os.path.join(DATA_CACHE_DIR, "all_documents.json")

# Constants for optimization
BATCH_SIZE = 20  # Number of projects to process in a batch
MAX_WORKERS = 10  # Maximum number of concurrent workers
PROGRESS_UPDATE_FREQUENCY = 10  # Update progress file every N projects
REQUEST_TIMEOUT = 30  # Timeout for HTTP requests in seconds
RETRY_ATTEMPTS = 3  # Number of retry attempts for failed requests
RETRY_DELAY = 2  # Delay between retries in seconds

def format_date(date_str: str) -> str:
    """Format date string to YYYY-MM-DD"""
    if not date_str or date_str == 'N/A':
        return 'N/A'
    return date_str.split('T')[0] if 'T' in date_str else date_str

def save_progress(processed_ids: List[str]):
    """Save processed project IDs to a JSON file."""
    with open('metadata_progress.json', 'w', encoding='utf-8') as f:
        json.dump({'processed_ids': processed_ids}, f, indent=4)

def load_progress() -> List[str]:
    """Load processed project IDs from a JSON file."""
    if os.path.exists('metadata_progress.json'):
        with open('metadata_progress.json', 'r', encoding='utf-8') as f:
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

def fetch_project_details_with_retry(project_id: str, max_retries=RETRY_ATTEMPTS) -> Dict:
    """
    Fetch detailed project information with retry mechanism.
    """
    retries = 0
    while retries <= max_retries:
        try:
            return fetch_project_details(project_id)
        except Exception as e:
            retries += 1
            if retries > max_retries:
                print(f"Failed to fetch project {project_id} after {max_retries} attempts: {e}")
                return {}
            print(f"Retry {retries}/{max_retries} for project {project_id}: {e}")
            time.sleep(RETRY_DELAY * retries)  # Exponential backoff

def fetch_project_details(project_id: str) -> Dict:
    """
    Fetch detailed project information from World Bank API for a specific project ID.
    Includes document URLs and implementing agency contacts from PIDs.
    """
    base_url = "https://search.worldbank.org/api/v3/projects"
    params = {
        'format': 'json',
        'fl': '*',
        'id': project_id,
        'apilang': 'en'
    }
    
    try:
        response = requests.get(base_url, params=params, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        data = response.json()
        
        if not data.get('projects'):
            print(f"No data found for project ID: {project_id}")
            return {}
            
        project_data = data['projects'].get(project_id, {})
        
        # Extract team leaders directly from the teamleadname field
        team_leaders = project_data.get('teamleadname', [])
        if isinstance(team_leaders, str):
            team_leaders = [team_leaders]
        
        # Create project URL
        project_url = f"https://projects.worldbank.org/en/projects-operations/project-detail/{project_id}"
        
        # Fetch project documents to get PIDs, PPs, and PADs
        from document_list_latest_document import fetch_project_documents
        project_obj = {'id': project_id, 'name': project_data.get('project_name', 'N/A'), 'status': project_data.get('status', 'N/A')}
        project_docs = fetch_project_documents(project_obj)
        
        # Initialize document URLs, dates, and implementing agencies contact
        pid_url = pp_url = pad_url = 'N/A'
        pid_date = pp_date = pad_date = 'N/A'
        implementing_agencies_contact = 'N/A'
        
        if project_docs and 'documents' in project_docs:
            for doc in project_docs['documents']:
                if doc['docty'] == 'Project Information Document' and pid_url == 'N/A':
                    pid_url = doc['pdfurl']
                    pid_date = format_date(doc['docdt']) if 'docdt' in doc and doc['docdt'] else 'N/A'
                    
                    # Try to extract implementing agencies from PID
                    try:
                        from pid_pdf_extract import extract_implementing_agencies
                        import urllib.request
                        if pid_url != 'N/A':
                            headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
                            req = urllib.request.Request(pid_url, headers=headers)
                            response = urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT)  # ← NEW METHOD
                            pdf_content = response.read()
                            agencies = extract_implementing_agencies(pdf_content)
                            if agencies:
                                implementing_agencies_contact = '; '.join(agencies)
                    except Exception as e:
                        print(f"Error extracting implementing agencies: {e}")
                
                elif doc['docty'] == 'Procurement Plan' and pp_url == 'N/A':
                    # Modified code to match the first file's function signature:
                    try:
                        from pp_pdf_extract import extract_consulting_firms_table
                        
                        # Get the pending rows using just the URL parameter
                        pending_rows = extract_consulting_firms_table(doc['pdfurl'])
                        
                        # If rows are found, update the pp_url and pp_date
                        if pending_rows:
                            # Add the project information to each row (since this is now handled outside the function)
                            for row in pending_rows:
                                # Make sure we don't overwrite existing values if they're already in the row
                                if 'Project ID' not in row:
                                    row['Project ID'] = project_id
                                if 'Project Name' not in row:
                                    row['Project Name'] = project_data.get('project_name', 'N/A')
                                if 'Document ID' not in row:
                                    row['Document ID'] = doc.get('id', 'N/A')
                                if 'Document Date' not in row:
                                    row['Document Date'] = format_date(doc.get('docdt', 'N/A')) if 'docdt' in doc and doc['docdt'] else 'N/A'
                            
                            pp_url = doc['pdfurl']
                            pp_date = format_date(doc['docdt']) if 'docdt' in doc and doc['docdt'] else 'N/A'
                            
                    except Exception as e:
                        print(f"Error checking procurement plan: {e}")
                
                elif doc['docty'] == 'Project Appraisal Document' and pad_url == 'N/A':
                    pad_url = doc['pdfurl']
                    pad_date = format_date(doc['docdt']) if 'docdt' in doc and doc['docdt'] else 'N/A'
        
        return {
            'Project ID': project_id,
            'Region': project_data.get('regionname', 'N/A'),
            'Country': project_data.get('countryshortname', 'N/A'),
            'Project Status': project_data.get('status', 'N/A'),
            'Project Name': project_data.get('project_name', 'N/A'),
            'Project Development Objective': project_data.get('pdo', 'N/A').replace('\n', '') if project_data.get('pdo') else 'N/A',
            'Implementing Agency': project_data.get('impagency', 'N/A'),
            'Implementing Agencies Contact': implementing_agencies_contact,
            'Consulting Services Required': project_data.get('cons_serv_reqd_ind', 'N/A'),
            'Project URL': project_url,
            'PID URL': pid_url,
            'PID Date': pid_date,
            'PP URL': pp_url,
            'PP Date': pp_date,
            'PAD URL': pad_url,
            'PAD Date': pad_date,
            'Last Stage Reached': project_data.get('last_stage_reached_name', 'N/A'),
            'Team Leader': ', '.join(team_leaders) if team_leaders else 'N/A',
            'Borrower': project_data.get('borrower', 'N/A'),
            'Approval Date': format_date(project_data.get('boardapprovaldate', 'N/A')),
            'Total Project Cost': project_data.get('curr_project_cost', 'N/A'),
            'Fiscal Year': project_data.get('fiscalyear', 'N/A'),
            'Commitment Amount': project_data.get('curr_total_commitment', 'N/A'),
            'Last Update Date': format_date(project_data.get('proj_last_upd_date', 'N/A')),
            'Closing Date': format_date(project_data.get('closingdate', 'N/A'))
        }
        
    except requests.exceptions.RequestException as e:
        print(f"Error fetching details for project {project_id}: {e}")
        return {}
    except Exception as e:
        print(f"Unexpected error for project {project_id}: {e}")
        return {}

def process_batch(project_batch, processed_ids_set: Set[str]):
    """Process a batch of projects and return their details"""
    results = []
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Submit all projects in the batch for processing
        future_to_project = {
            executor.submit(fetch_project_details_with_retry, project['id']): project['id']
            for project in project_batch
        }
        
        # Process completed futures as they complete
        for future in concurrent.futures.as_completed(future_to_project):
            project_id = future_to_project[future]
            try:
                details = future.result()
                if details:
                    results.append(details)
                    processed_ids_set.add(project_id)
            except Exception as e:
                print(f"Error processing project {project_id}: {e}")
    
    return results

#new function for faster processing
def process_and_save_projects(filename: str = None):
    """
    Process projects in batches and save them to CSV with progress tracking.
    """
    # Add this at the beginning of the function to create the date-based filename
    if filename is None:
        current_date = datetime.now().strftime("%d%m%Y")
        output_dir = get_output_directory()
        filename = os.path.join(output_dir, f"worldbank_projects_metadata_{current_date}.csv")
        
    # Load previously processed IDs
    processed_ids = set(load_progress())
    existing_records = set(get_existing_records(filename))
    processed_ids.update(existing_records)
    
    # Load projects and documents from cache
    if not os.path.exists(PROJECTS_FILE) or not os.path.exists(DOCUMENTS_FILE):
        print("Error: Cache files not found. Run unified_fetch.py first.")
        return
    
    with open(PROJECTS_FILE, 'r') as f:
        project_list = json.load(f)
    
    with open(DOCUMENTS_FILE, 'r') as f:
        all_documents = json.load(f)
    
    if not project_list:
        print("No projects found")
        return
    
    remaining_projects = [p for p in project_list if p['id'] not in processed_ids]
    
    print(f"Found {len(project_list)} total projects.")
    print(f"Already processed: {len(processed_ids)} projects")
    print(f"Remaining to process: {len(remaining_projects)} projects")
    
    if not remaining_projects:
        print("All projects have been processed!")
        return
    
    # Updated fieldnames...
    fieldnames = [
        'Project ID', 'Region', 'Country', 'Project Status', 'Project Name',
        'Project Development Objective', 'Implementing Agency', 'Implementing Agencies Contact',
        'Consulting Services Required', 'Project URL', 
        'PID URL', 'PID Date', 'PP URL', 'PP Date', 'PAD URL', 'PAD Date',
        'Last Stage Reached', 'Team Leader', 'Borrower', 'Approval Date',
        'Total Project Cost', 'Fiscal Year', 'Commitment Amount', 'Last Update Date', 'Closing Date'
    ]
    
    try:
        # Open file in append mode if it exists and has headers
        file_exists = os.path.exists(filename) and os.path.getsize(filename) > 0
        mode = 'a' if file_exists else 'w'
        
        with open(filename, mode, newline='', encoding='utf-8') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            if not file_exists:
                writer.writeheader()
            
            # Split remaining projects into batches
            total_processed = 0
            update_counter = 0
            
            # Process projects in batches
            for i in range(0, len(remaining_projects), BATCH_SIZE):
                batch = remaining_projects[i:i+BATCH_SIZE]
                print(f"Processing batch {i//BATCH_SIZE + 1}/{(len(remaining_projects) + BATCH_SIZE - 1) // BATCH_SIZE}: {len(batch)} projects")
                
                # Modify this part to use cached documents
                batch_results = []
                
                with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                    # Create a modified version of fetch_project_details that uses cached data
                    def process_project_with_cache(project):
                        project_id = project['id']
                        project_docs = all_documents.get(project_id, {})
                        
                        # Now call a modified version of fetch_project_details
                        # that uses project_docs instead of making API calls
                        return fetch_project_details_from_cache(project, project_docs, fieldnames)
                    
                    # Submit all projects in the batch for processing
                    future_to_project = {
                        executor.submit(process_project_with_cache, project): project['id']
                        for project in batch
                    }
                    
                    # Process completed futures
                    for future in concurrent.futures.as_completed(future_to_project):
                        project_id = future_to_project[future]
                        try:
                            details = future.result()
                            if details:
                                batch_results.append(details)
                                processed_ids.add(project_id)
                        except Exception as e:
                            print(f"Error processing project {project_id}: {e}")
                
                # Write batch results to CSV
                if batch_results:
                    writer.writerows(batch_results)
                    csvfile.flush()
                    
                    # Update counts
                    total_processed += len(batch_results)
                    update_counter += len(batch_results)
                    
                    # Update progress file periodically
                    if update_counter >= PROGRESS_UPDATE_FREQUENCY:
                        save_progress(list(processed_ids))
                        update_counter = 0
                        
                print(f"Progress: {total_processed}/{len(remaining_projects)} projects processed")
                
        print(f"Successfully completed processing and saving {total_processed} projects to {filename}")
    except Exception as e:
        print(f"Error during processing and saving: {e}")
    finally:
        # Save final progress even if there was an error
        save_progress(list(processed_ids))

# Add this new function (new function for faster processing)
def fetch_project_details_from_cache(project, project_docs, fieldnames):
    """
    Create project details using cached project and document data.
    """
    project_id = project['id']
    
    # Extract info directly from project
    project_data = {
        'Project ID': project_id,
        'Region': project.get('region', 'N/A'),
        'Country': project.get('country', 'N/A'),
        'Project Status': project.get('status', 'N/A'),
        'Project Name': project.get('name', 'N/A'),
        # Initialize other fields that will be populated later
        'Region': 'N/A',
        'Country': 'N/A',
        'Implementing Agencies Contact': 'N/A',
        'PID URL': 'N/A',  # Initialize this properly
        'PID Date': 'N/A',
        'PP URL': 'N/A',
        'PP Date': 'N/A',
        'PAD URL': 'N/A', 
        'PAD Date': 'N/A'
    }
    
    # Set default values for all fields
    for field in fieldnames:
        if field not in project_data:
            project_data[field] = 'N/A'
    
    # If we have project documents, extract document info
    if project_docs and 'documents' in project_docs:
        for doc in project_docs['documents']:
            if doc['docty'] == 'Project Information Document':
                project_data['PID URL'] = doc['pdfurl']
                project_data['PID Date'] = format_date(doc['docdt']) if 'docdt' in doc and doc['docdt'] else 'N/A'
            
            elif doc['docty'] == 'Procurement Plan':
                project_data['PP URL'] = doc['pdfurl']
                project_data['PP Date'] = format_date(doc['docdt']) if 'docdt' in doc and doc['docdt'] else 'N/A'
            
            elif doc['docty'] == 'Project Appraisal Document':
                project_data['PAD URL'] = doc['pdfurl']
                project_data['PAD Date'] = format_date(doc['docdt']) if 'docdt' in doc and doc['docdt'] else 'N/A'
    
    # For additional metadata, we still need to make one API call per project
    # This could potentially be optimized further by adding a metadata cache
    # But for now, keep this one API call for complete data
    try:
        base_url = "https://search.worldbank.org/api/v3/projects"
        params = {
            'format': 'json',
            'fl': '*',
            'id': project_id,
            'apilang': 'en'
        }
        
        response = requests.get(base_url, params=params, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        data = response.json()
        
        if data.get('projects') and project_id in data['projects']:
            extra_data = data['projects'][project_id]
            
            # Update with additional metadata
            project_data.update({
                'Region': extra_data.get('regionname', 'N/A'),  # Fixed: Get region from API response
                'Country': extra_data.get('countryshortname', 'N/A'),  # Fixed: Get country from API response
                'Project Development Objective': extra_data.get('pdo', 'N/A').replace('\n', '') if extra_data.get('pdo') else 'N/A',
                'Implementing Agency': extra_data.get('impagency', 'N/A'),
                'Consulting Services Required': extra_data.get('cons_serv_reqd_ind', 'N/A'),
                'Project URL': f"https://projects.worldbank.org/en/projects-operations/project-detail/{project_id}",
                'Last Stage Reached': extra_data.get('last_stage_reached_name', 'N/A'),
                'Team Leader': ', '.join(extra_data.get('teamleadname', [])) if isinstance(extra_data.get('teamleadname'), list) else extra_data.get('teamleadname', 'N/A'),
                'Borrower': extra_data.get('borrower', 'N/A'),
                'Approval Date': format_date(extra_data.get('boardapprovaldate', 'N/A')),
                'Total Project Cost': extra_data.get('curr_project_cost', 'N/A'),
                'Fiscal Year': extra_data.get('fiscalyear', 'N/A'),
                'Commitment Amount': extra_data.get('curr_total_commitment', 'N/A'),
                'Last Update Date': format_date(extra_data.get('proj_last_upd_date', 'N/A')),
                'Closing Date': format_date(extra_data.get('closingdate', 'N/A'))
            })

            # Extract implementing agencies from PID if available
            if project_data['PID URL'] != 'N/A':
                try:
                    from pid_pdf_extract import extract_implementing_agencies
                    import urllib.request
                    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
                    req = urllib.request.Request(project_data['PID URL'], headers=headers)
                    response = urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT)
                    pdf_content = response.read()
                    agencies = extract_implementing_agencies(pdf_content)
                    if agencies:
                        project_data['Implementing Agencies Contact'] = '; '.join(agencies)
                except Exception as e:
                    print(f"Error extracting implementing agencies for {project_id}: {e}")

    except Exception as e:
        print(f"Error fetching additional metadata for project {project_id}: {e}")
    
    return project_data

if __name__ == "__main__":
    process_and_save_projects()