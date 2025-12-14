import requests
from typing import List, Dict
import time
import pdfplumber
import pandas as pd
from io import BytesIO
import csv
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import math
import csv
import json
import os
from typing import List, Dict

def save_progress(pending_projects):
    """Save pending project and document IDs to a JSON file."""
    with open('progress.json', 'w', encoding='utf-8') as f:
        json.dump(pending_projects, f, indent=4, ensure_ascii=False)

def load_progress():
    """Load pending project and document IDs from a JSON file."""
    if os.path.exists('progress.json'):
        with open('progress.json', 'r') as f:
            return json.load(f)
    return {}

def sanitize_string(text: str) -> str:
    """
    Sanitize string by removing newlines, extra spaces and converting to lowercase
    """
    if not isinstance(text, str):
        return ""
    return " ".join(text.lower().strip().replace("\n", " ").split())

count=0
doc_count=0
def extract_pending_implementation_rows_from_url(pdf_url):
    """
    Downloads a PDF from a given URL, extracts tables, filters rows where "Process Status" = "Pending Implementation",
    and returns 1 if such rows exist, otherwise returns 0.
    """
    try:
        response = requests.get(pdf_url)
        response.raise_for_status()

        with pdfplumber.open(BytesIO(response.content)) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                for table in tables:
                    df = pd.DataFrame(table)

                    if df.empty or len(df) < 2:
                        continue

                    top_header = [col.strip().lower().replace("\n", " ") for col in df.iloc[0].dropna().tolist()]

                    if "consulting firms" in top_header:
                        detected_headers = df.iloc[1].dropna().tolist()
                        column_names = detected_headers
                        df = df[1:]
                        df = df.iloc[:, :len(column_names)]
                        df.columns = column_names
                        df.columns = [col.strip().lower().replace("\n", " ") for col in df.columns]

                        if "process status" in df.columns:
                            df = df.map(lambda x: x.strip().lower().replace("\n", " ") if isinstance(x, str) else x)
                            df.dropna(axis=1, how="all").reset_index(drop=True)
                            df = df.dropna(how="all").reset_index(drop=True)
                            filtered_rows = df[df["process status"].str.replace(" ", "", regex=False)== "pendingimplementation"]
                            filtered_rows = filtered_rows.dropna(how="all").reset_index(drop=True)

                            if not filtered_rows.empty:
                                return 1

        return 0
    except Exception as e:
        print(f"Error processing PDF {pdf_url}: {str(e)}")
        return 0

def fetch_worldbank_projects(status_filters: List[str] = ['Pipeline', 'Active']) -> List[Dict[str, str]]:
    """
    Fetch project details from World Bank API with specified status filters.
    """
    base_url = "https://search.worldbank.org/api/v3/projects"
    params = {
        'format': 'json',
        'rows': 500,
        'fl': 'id,project_name,status',
        'apilang': 'en'
    }
    
    all_projects = []
    offset = 0
    
    while True:
        params['os'] = offset
        try:
            response = requests.get(base_url, params=params)
            response.raise_for_status()
            data = response.json()
            projects = data.get('projects', {})
            
            if not projects:
                break
            
            for proj_id, project_data in projects.items():
                if isinstance(project_data, dict):
                    project_status = project_data.get('status')
                    project_name = project_data.get('project_name', 'N/A')
                    if project_status in status_filters:
                        all_projects.append({
                            'id': proj_id,
                            'name': project_name,
                            'status': project_status
                        })
            
            offset += len(projects)
            total_results = int(data.get('total', '0'))
            if offset >= total_results:
                break
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching projects: {e}")
            break
        except Exception as e:
            print(f"Unexpected error: {e}")
            break
            
    return all_projects

def fetch_project_documents(project: Dict[str, str]) -> Dict[str, str]:
    """
    Fetch document IDs and additional fields for a specific project ID.
    """
    base_url = "https://search.worldbank.org/api/v2/wds"
    params = {
        'format': 'json',
        'includepublicdocs': 1,
        'fl': 'docna,lang,docty,repnb,docdt,doc_authr,available_in,display_title,pdfurl',
        'rows': 500,
        'proid': project['id'],
        'apilang': 'en',
        'fct': 'countryname'
    }
    
    all_documents = []
    offset = 0
    
    
    while True:
        params['os'] = offset
        try:
            response = requests.get(base_url, params=params)
            response.raise_for_status()
            data = response.json()
            
            documents = data.get('documents', {})
            if not documents:
                break
            
            for doc_id, doc_data in documents.items():
                if isinstance(doc_data, dict) and doc_data.get('docty') == 'Procurement Plan':
                    doc_info = {
                        'id': doc_id,
                        'display_title': doc_data.get('display_title', ''),
                        'pdfurl': doc_data.get('pdfurl', ''),
                        'docty':doc_data.get('docty')
                    }
                    all_documents.append(doc_info)
            
            offset += len(documents)
            total_results = int(data.get('total', '0'))
            if offset >= total_results:
                break
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching documents for project {project['id']}: {e}")
            break
            
    return {
        "id": project['id'],
        "name": project['name'],
        "status": project['status'],
        "documents": all_documents
    }

def process_project_chunk(projects: List[Dict], csv_filename: str):
    """ Process a chunk of projects and save results immediately to CSV. """
    pending_projects = load_progress()
    
    with open(csv_filename, 'a', newline='', encoding='utf-8') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=[
            'Project ID', 'Project Name', 'Project Status', 'Document ID', 
            'Document Title', 'PDF URL', 'DOCUMENT TYPE', 'Has Pending Implementation'
        ])
        
        for project in projects:
            project_id = project['id']
            global count
            count += 1
            print(f"{count}. Processing project: {project_id}")
            # Skip already processed projects
            if project_id in pending_projects and pending_projects[project_id] == "completed":
                continue
            
            
            
            project_data = fetch_project_documents(project)
            
            # If project is not in pending_projects, initialize it
            if project_id not in pending_projects:
                pending_projects[project_id] = []
            
            for doc in project_data.get("documents", []):
                doc_id = doc['id']
                
                # Skip already processed documents
                if doc_id in pending_projects[project_id]:
                    continue  
                global doc_count
                doc_count+=1
                print(f"   {doc_count}.Processing doc.......{doc_id}")
                has_pending_impl=0
                has_pending_impl = extract_pending_implementation_rows_from_url(doc['pdfurl'])
                
                if has_pending_impl:
                    print(f"          Approved document: {doc_id}")
                    writer.writerow({
                        'Project ID': project_data['id'],
                        'Project Name': project_data['name'],
                        'Project Status': project_data['status'],
                        'Document ID': doc['id'],
                        'Document Title': doc['display_title'],
                        'PDF URL': doc['pdfurl'],
                        'DOCUMENT TYPE': doc['docty'],
                        'Has Pending Implementation': 'Pending Implementation'
                    })
                    csvfile.flush()
                
                pending_projects[project_id].append(doc_id)
                save_progress(pending_projects)
            
            # Mark project as fully processed
            pending_projects[project_id] = "completed"
            save_progress(pending_projects)



def process_and_save_to_csv():
    """
    Main function to process projects and save relevant data to CSV
    """
    # Create CSV filename with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_filename = f"world_bank_projects_{timestamp}.csv"
    
    # Create CSV file with headers
    # with open(csv_filename, 'w', newline='', encoding='utf-8') as csvfile:
    #     writer = csv.DictWriter(csvfile, fieldnames=[
    #         'Project ID', 'Project Name', 'Project Status', 'Document ID', 
    #         'Document Title', 'PDF URL', 'DOCUMENT TYPE', 'Has Pending Implementation'
    #     ])
    #     writer.writeheader()
    # csv_filename="world_bank_projects_20250207_225647.csv"
    print("Fetching project IDs...")
    projects = fetch_worldbank_projects()
    total_projects = len(projects)
    
    print(f"\nFound {total_projects} projects. Processing in chunks...")
    
    # Define chunk size and calculate number of chunks
    # chunk_size = 10  # Adjust this value based on your needs
    # num_chunks = math.ceil(total_projects / chunk_size)
    
    # Process chunks in parallel using ThreadPoolExecutor
    # with ThreadPoolExecutor(max_workers=3) as executor:  # Adjust max_workers as needed
    #     futures = []
    # for i in range(num_chunks):
    #     start_idx = i * chunk_size
    #         futures.append(
    #             executor.submit(
    process_project_chunk(projects,csv_filename)
            #     )
            # )
    
    print(f"\nProcessing complete!")
    print(f"Results saved to: {csv_filename}")

if __name__ == "__main__":
    process_and_save_to_csv()