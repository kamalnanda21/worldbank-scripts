import requests
from typing import Dict, List
from itertools import groupby
from operator import itemgetter
from datetime import datetime
from project_list_active_pipeline import fetch_worldbank_projects

def parse_date(date_str: str) -> datetime:
    """
    Parse date string to datetime object.
    Returns minimum datetime if date string is invalid.
    """
    try:
        return datetime.strptime(date_str, '%Y-%m-%d')
    except (ValueError, TypeError):
        return datetime.min

def fetch_project_documents(project: Dict[str, str], existing_docs: List[Dict] = None) -> Dict[str, str]:
    """
    Fetch document IDs and additional fields for a specific project ID.
    Compares with existing documents to only keep the latest versions.
    
    Args:
        project: Dictionary containing project details
        existing_docs: List of existing documents for comparison (optional)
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
    
    # Create a dictionary of existing documents with their dates
    existing_doc_dates = {}
    if existing_docs:
        for doc in existing_docs:
            doc_type = doc['docty']
            doc_date = parse_date(doc['docdt'])
            if doc_type not in existing_doc_dates or doc_date > parse_date(existing_doc_dates[doc_type]['docdt']):
                existing_doc_dates[doc_type] = doc
    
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
                if isinstance(doc_data, dict) and doc_data.get('docty') in [
                    'Procurement Plan',
                    'Project Information Document',
                    'Project Appraisal Document'
                ]:
                    doc_info = {
                        'id': doc_id,
                        'display_title': ' '.join(doc_data.get('display_title', '')
                                                .strip()
                                                .replace('\n', ' ')
                                                .replace('\r', ' ')
                                                .replace('- ', '-')
                                                .replace(' -', '-')
                                                .split()),
                        'pdfurl': doc_data.get('pdfurl', ''),
                        'docty': doc_data.get('docty'),
                        'docdt': doc_data.get('docdt', '')
                    }
                    
                    # Compare with existing document of the same type
                    doc_type = doc_info['docty']
                    new_date = parse_date(doc_info['docdt'])
                    
                    if doc_type in existing_doc_dates:
                        existing_date = parse_date(existing_doc_dates[doc_type]['docdt'])
                        if new_date > existing_date:
                            # Replace existing document with new one
                            existing_doc_dates[doc_type] = doc_info
                    else:
                        # Add new document type
                        existing_doc_dates[doc_type] = doc_info
                    
                    all_documents.append(doc_info)
            
            offset += len(documents)
            total_results = int(data.get('total', '0'))
            if offset >= total_results:
                break
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching documents for project {project['id']}: {e}")
            break

    # Get the latest documents (either existing or new)
    latest_docs = list(existing_doc_dates.values())
    
    # Sort by document type and date for consistency
    latest_docs.sort(key=lambda x: (x['docty'], x['docdt']), reverse=True)

    return {
        "id": project['id'],
        "name": project['name'],
        "status": project['status'],
        "documents": latest_docs
    }

def get_batches(data: List[Dict[str, str]], batch_size: int) -> List[List[Dict[str, str]]]:
    """
    Splits a list of data into batches of given batch_size.
    """
    return [data[i:i + batch_size] for i in range(0, len(data), batch_size)]

if __name__ == "__main__":
    print("Fetching all documents with Procurement Plan and Project Information Document Status...")
    
    # Get projects first (using the existing function)
    projects = fetch_worldbank_projects(['Pipeline', 'Active'])
    print(f"\nFound {len(projects)} total projects")
    
    # --- New Batch Processing Section ---
    # Without affecting any core logic, we split the projects into batches.
    # Here, we choose a batch size of 50 (similar to processing first 50 projects),
    # but you can adjust the batch size as needed.
    BATCH_SIZE = 50
    batches = get_batches(projects, BATCH_SIZE)
    
    # Process projects and maintain document history
    project_document_history = {}
    
    # Loop through each batch
    for batch_index, batch in enumerate(batches, start=1):
        print(f"\nProcessing batch {batch_index} with {len(batch)} projects:")
        for i, project in enumerate(batch, 1):
            # Get existing documents for this project if any
            existing_docs = project_document_history.get(project['id'], {}).get('documents', [])
            
            # Fetch new documents, comparing with existing ones
            project_docs = fetch_project_documents(project, existing_docs)
            
            # Update document history
            project_document_history[project['id']] = project_docs
            
            print(f"\nProject {i} in batch {batch_index}:")
            print(f"ID: {project_docs['id']}")
            print(f"Name: {project_docs['name']}")
            print(f"Status: {project_docs['status']}")
            print(f"Number of documents found: {len(project_docs['documents'])}")
            
            # Print document details
            if project_docs['documents']:
                print("\nDocument details:")
                for doc in project_docs['documents']:
                    print(f"- {doc['docty']}: {doc['display_title']}")
                    print(f"  Date: {doc['docdt']}")
                    print(f"  URL: {doc['pdfurl']}")
                    print()
        # If you wish to process only the first batch (to mimic previous behavior on first 50 projects),
        # uncomment the next line.
        # break